"""Public HTTP and HTML checks for the incident report journeys."""

import json
import re
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.message import Message
from functools import cached_property
from html.parser import HTMLParser
from urllib.parse import urlencode, urljoin, urlsplit

from lib import expect

REPORT = "/timeline/report"
FILENAME = "incident-report.html"
FILTER = ("start", "end", "key", "value")
EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
VOID = set("area base br col embed hr img input link meta param source track wbr".split())
BLOCK = set("article aside blockquote dd details div dl dt figcaption figure footer h1 h2 h3 h4 h5 h6 "
            "header label li main ol p pre section summary table tbody td th thead time tr ul".split())
LABEL = re.compile(r"^(Previous|Match|Next)(?:[ \t]*:[ \t]*|[ \t]+(?=2026-|INFO |WARN |Jan |192\.)|$)", re.I)
FIELD_LABELS = {
    "class_uid": "class uid",
    "user.name": "user name",
    "src_endpoint.ip": "source endpoint IP",
    "status_id": "status id",
    "http_request.url.path": "URL path",
    "http_response.code": "response code",
}


def stamp(second):
    return (EPOCH + timedelta(seconds=second)).isoformat().replace("+00:00", "Z")


def row(second, line):
    return {"ts": stamp(second), "line": line}


def remaining(args, limit, expected, reserve=6):
    left = min(limit, args.deadline - time.monotonic() - reserve)
    expect(left > 0, expected, "journey deadline expired")
    return left


@contextmanager
def serving(args, bog):
    try:
        bog.start(timeout=remaining(args, 10, "GET /healthz to return 200 within 10s"), request_timeout=5)
        yield
        expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
        code = bog.stop(timeout=remaining(args, 4, expected, reserve=2))
        expect(code == 0, expected, f"already exited with status {bog.proc.returncode}"
               if code is None else f"exit {code}")
    finally:
        bog.kill(timeout=2)


def request(args, bog, method, path, body=None, content_type=None):
    expected = f"{method} {path} to complete within 5s"
    headers = {"Content-Type": content_type} if content_type else None
    return bog.request(method, path, body, headers, timeout=remaining(args, 5, expected))


def fixture(rows):
    return "".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n" for row in rows).encode("utf-8")


def ingest(args, bog, data):
    response = request(args, bog, "POST", "/ingest", data, "application/x-ndjson")
    check_status(response, 204, f"POST /ingest ({len(data)} bytes)")


def header(response, name):
    return next((value for key, value in response[1].items() if key.lower() == name.lower()), "")


def check_status(response, wanted, action):
    status, _, body = response
    expect(status == wanted, f"{action} to return HTTP {wanted}", f"HTTP {status}, body {body[:200]!r}")


def disposition(response):
    message = Message()
    message["Content-Disposition"] = header(response, "Content-Disposition")
    return message.get_content_disposition(), message.get_filename()


def attachment(response):
    check_status(response, 200, "POST /timeline/report")
    media_type = header(response, "Content-Type").partition(";")[0].strip().lower()
    expect(media_type == "text/html" and disposition(response) == ("attachment", FILENAME),
           f"an HTML attachment named {FILENAME}", f"Content-Type {media_type!r}, "
           f"Content-Disposition {header(response, 'Content-Disposition')!r}")
    return response[2]


def decode(response):
    message = Message()
    message["Content-Type"] = header(response, "Content-Type")
    try:
        return response[2].decode(message.get_content_charset() or "utf-8")
    except (LookupError, UnicodeError) as exc:
        expect(False, "decodable HTML", repr(exc))


class Node:
    def __init__(self, tag, attrs, parent):
        self.tag, self.attrs, self.parent = tag, dict(attrs), parent
        self.parts = []

    def ancestors(self):
        node = self
        while node is not None:
            yield node
            node = node.parent

    def hidden(self):
        return self.tag in {"head", "script", "style", "template", "noscript"} or "hidden" in self.attrs or bool(
            re.search(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)\b", self.attrs.get("style") or "", re.I))

    @cached_property
    def text(self):
        return self.render("text")

    @cached_property
    def preview(self):
        if self.tag == "details":
            summary = next((part for part in self.parts if isinstance(part, Node) and part.tag == "summary"), None)
            if summary is not None:
                return summary.text
        return self.render("preview")

    def render(self, projection):
        if self.hidden():
            return ""
        chunks = []
        for part in self.parts:
            if isinstance(part, str):
                chunks.append(part)
            elif part.tag == "br":
                chunks.append("\n")
            else:
                text = getattr(part, projection)
                standalone_label = LABEL.fullmatch(text.strip())
                chunks.append(f"\n{text}\n" if part.tag in BLOCK or standalone_label else text)
        return "".join(chunks)

    @cached_property
    def row_controls(self):
        return (int(self.tag == "input" and self.attrs.get("name") == "row")
                + sum(part.row_controls for part in self.parts if isinstance(part, Node)))


class Page(HTMLParser):
    def __init__(self, html):
        super().__init__(convert_charrefs=True)
        self.root = Node("document", {}, None)
        self.stack = [self.root]
        self.nodes = []
        self.feed(html)
        self.close()

    def handle_starttag(self, tag, attrs):
        node = Node(tag, attrs, self.stack[-1])
        self.stack[-1].parts.append(node)
        self.nodes.append(node)
        if tag not in VOID:
            self.stack.append(node)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, 0, -1):
            if self.stack[index].tag == tag:
                del self.stack[index:]
                return

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def handle_data(self, data):
        self.stack[-1].parts.append(data)


def owner(control, forms):
    if "form" in control.attrs:
        return forms.get(control.attrs["form"])
    return next((node for node in control.ancestors() if node.tag == "form"), None)


def row_index(checkbox, records):
    for scope in checkbox.ancestors():
        if scope.tag in {"form", "body", "html", "document"} or scope.row_controls != 1:
            break
        content = scope.preview
        raw = [i for i, record in enumerate(records) if record["line"] in content]
        times = [i for i, record in enumerate(records) if record["ts"] in content]
        if len(raw) == 1 and (not times or raw[0] in times):
            return raw[0]
        if len(times) == 1:
            return times[0]
        prefixes = [i for i in times if records[i]["line"][:30] in content]
        if len(prefixes) == 1:
            return prefixes[0]
    return None


def timeline(args, bog, start, end, key, value, records):
    params = dict(zip(FILTER, (stamp(start), stamp(end), key, value)))
    path = "/timeline?" + urlencode(params)
    response = request(args, bog, "GET", path)
    check_status(response, 200, "GET /timeline")
    page = Page(decode(response))
    forms = {node.attrs["id"]: node for node in page.nodes if node.tag == "form" and node.attrs.get("id")}
    download = []
    for node in page.nodes:
        label = node.text if node.tag == "button" else node.attrs.get("value") or ""
        if node.tag not in {"button", "input"} or " ".join(label.split()).casefold() != "download incident report":
            continue
        if ("disabled" in node.attrs or any(ancestor.hidden() for ancestor in node.ancestors())
                or (node.attrs.get("type") or ("submit" if node.tag == "button" else "")).lower() != "submit"):
            continue
        form = owner(node, forms)
        if form is None:
            continue
        method = node.attrs.get("formmethod", form.attrs.get("method", "get")) or ""
        action = node.attrs.get("formaction", form.attrs.get("action", "")) or ""
        target = urlsplit(urljoin(bog.base + path, action))
        if method.lower() == "post" and target.geturl() == bog.base + REPORT:
            download.append(form)
    expect(len(download) == 1, "one Download incident report form submitting POST /timeline/report",
           f"{len(download)} matching forms")
    fields, choices = [], []
    for node in page.nodes:
        if node.tag != "input" or owner(node, forms) is not download[0]:
            continue
        name = node.attrs.get("name")
        if name in FILTER:
            fields.append((name, node.attrs.get("value")))
        if name == "row":
            token = node.attrs.get("value")
            expect((node.attrs.get("type") or "").lower() == "checkbox" and token and "disabled" not in node.attrs
                   and not any(ancestor.hidden() for ancestor in node.ancestors()),
                   "a visible, enabled row checkbox with an opaque value", repr(node.attrs))
            choices.append((row_index(node, records), token))
    expect(len(fields) == len(FILTER) and dict(fields) == params, "form fields matching the timeline search",
           repr(fields))
    expect(len({token for _, token in choices}) == len(choices), "a distinct opaque value per row checkbox",
           f"{len(choices)} checkboxes with duplicate values")
    return page, fields, choices


def submit(args, bog, fields, *tokens):
    return request(args, bog, "POST", REPORT, urlencode(fields + [("row", token) for token in tokens]),
                   "application/x-www-form-urlencoded")


def field_matches(text, field, value):
    labels = (field, FIELD_LABELS[field])
    for label in labels:
        if re.search(r'(?<![\w.])["\']?(?i:' + re.escape(label) + r')["\']?\s*(?:[:=]\s*|\s+)["\']?' +
                     re.escape(value) + r'(?=$|[\s"\',;)}\]])', text):
            return True
    for brace in re.finditer(r"\{", text):
        try:
            data, _ = json.JSONDecoder().raw_decode(text[brace.start():])
        except (ValueError, RecursionError):
            continue
        for key in field.split("."):
            data = data.get(key) if isinstance(data, dict) else None
        if str(data) == value:
            return True
    return False


def report_pieces(text, raws):
    """Read exact raw snippets and their labels in document order."""
    pieces = []
    for line in text.splitlines():
        stripped = line.lstrip(" \t")
        label = LABEL.match(stripped)
        if label:
            pieces.append(label[1].title())
            line = stripped[label.end():]
        if line in raws:
            pieces.append(line)
    return pieces


def check_report(html, records, entries, *, absent=()):
    page = Page(html)
    raws = {record["line"] for record in records}
    text = page.root.text
    pieces = report_pieces(text, raws)
    expected_matches = [selected["line"] for _, selected, _, _ in entries]
    matches = [raw for label, raw in zip(pieces, pieces[1:]) if label == "Match"]
    expect(matches == expected_matches and len(pieces) == 6 * len(entries),
           f"exactly {len(entries)} report entries in match order with three labeled raw lines each",
           repr(pieces[:18]))
    for record in absent:
        expect(record["line"] not in text and record["line"] not in html,
               f"the report to omit {record['line']!r}", "the unselected line is present")
    for previous, selected, following, fields in entries:
        wanted = {"Previous": previous["line"], "Match": selected["line"], "Next": following["line"]}
        scope = None
        for node in (page.root, *page.nodes):
            if selected["line"] not in node.text:
                continue
            parts = report_pieces(node.text, raws)
            if len(parts) == 6 and dict(zip(parts[::2], parts[1::2])) == wanted:
                scope = node
                break
        expect(scope is not None,
               f"match at {selected['ts']} with exact Previous, Match, and Next text {wanted!r}",
               repr(pieces[:18]))
        # Remove context blocks so a neighbor's timestamp or mapped fields cannot satisfy a check.
        metadata = scope.text
        for node in page.nodes:
            if scope in node.ancestors() and report_pieces(node.text, raws) in (
                    ["Previous", previous["line"]], ["Next", following["line"]]):
                metadata = metadata.replace(node.text, "", 1)
        for raw in (previous["line"], selected["line"], following["line"]):
            metadata = metadata.replace(raw, "")
        readable = " ".join(metadata.split())
        expect(selected["ts"] in readable, f"match {selected['line']!r} to show {selected['ts']}",
               repr(readable[:300]))
        if fields:
            expect(all(field_matches(readable, name, value) for name, value in fields.items()),
                   f"match at {selected['ts']} to display {fields!r}", repr(readable[:400]))
        else:
            names = "|".join(re.escape(label) for pair in FIELD_LABELS.items() for label in pair)
            names += r"|\b\w+_(?:uid|id)\b|\b[a-z_]\w*\.[a-z_]\w*\b"
            expect(not re.search(names, readable, re.I), f"match at {selected['ts']} to have no mapped fields",
                   repr(readable[:400]))
