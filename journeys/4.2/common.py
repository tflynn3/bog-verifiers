"""Shared-mode HTTP and rendered timeline checks for release 4.2."""

import base64
import html
import json
import os
import re
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode, urljoin, urlsplit

from lib import expect

sys.path.append(str(Path(__file__).resolve().parents[1] / "3.1"))
from checks import Page, decode, disposition, field_matches, header, owner, stamp

PROJECTS = ("a", "b", "c")
TIMELINE = "/projects/timeline"
REPORT = TIMELINE + "/report"
STAMP = re.compile(r"\b2026-01-02[T ]00:\d{2}:\d{2}(?:\.0+)?(?:Z|\+00:00| UTC)\b")
OLDER = re.compile(r"\b(?:older|earlier)\b[^.!?]*\b(?:omitted|hidden|excluded|not (?:shown|displayed))\b|"
                   r"\b(?:omitted|hidden|excluded)\b[^.!?]*\b(?:older|earlier)\b|"
                   r"\b(?:showing|displaying) (?:the )?(?:latest|newest|most recent) 100\b|"
                   r"\b(?:latest|newest|most recent) 100 matches (?:shown|displayed)\b|"
                   r"\b100 (?:of|out of) 120\b", re.I)
ROW_TAGS = {"summary", "article", "section", "li", "tr", "details", "div", "header", "h2", "h3", "h4", "p"}
PROJECT_LABEL = re.compile(r"(?im)\bproject(?:\s*[:=]\s*|\s+)([abc])\b|^[ \t]*([abc])[ \t]*$")
CONTEXT_LABEL = re.compile(r"(?im)^[ \t]*(previous|before|match|next|after)"
                           r"(?: (?:row|line))?(?:[ \t]*:|[ \t]*$)")
RAW_LABEL = re.compile(r"(?i)^(?:previous|before|match|next|after)(?: (?:row|line))?[ \t]*:[ \t]*")


def grants(*permissions, projects=PROJECTS):
    return {project: permissions for project in projects}


def budget(deadline, limit, action):
    left = min(deadline - time.monotonic(), limit)
    expect(left > 0, action, "deadline expired")
    return left


@contextmanager
def serving(args, bog, **accounts):
    bog.data_dir.mkdir(mode=0o700)
    bog.data_dir.chmod(0o700)
    config = bog.data_dir.with_name("projects.json")
    fd = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": PROJECTS, "accounts": {
            name: {"password": name, "grants": permissions}
            for name, permissions in {"writer": grants("send"), **accounts}.items()
        }}, stream)
    bog.extra_args.extend(("-project-config", str(config)))
    try:
        timeout = budget(args.deadline - 6, 10, "GET /healthz to return HTTP 200 within 10s")
        bog.start(timeout=timeout, request_timeout=5, create_data_dir=False)
        yield
    finally:
        failed = sys.exc_info()[0] is not None
        if bog.proc is not None:
            expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
            try:
                code = bog.stop(timeout=budget(args.deadline - 2, 4, expected))
                if not failed:
                    expect(code == 0, expected, f"exit {code}" if code is not None
                           else f"already exited with status {bog.proc.returncode}")
            except Exception:
                bog.kill(timeout=2)
                if not failed:
                    raise


def request(args, bog, method, path, account=None, *, status=200, body=None, content_type=None, deadline=None):
    headers = {}
    if account is not None:
        credentials = f"{account}:{account}".encode("ascii")
        headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode("ascii")
    if content_type:
        headers["Content-Type"] = content_type
    deadline = min(args.deadline - 6, deadline) if deadline is not None else args.deadline - 6
    response = bog.request(method, path, body, headers,
                           timeout=budget(deadline, 5, f"{method} {path} to complete within 5s"))
    expect(response[0] == status, f"{method} {path} as {account or 'unauthenticated'} to return HTTP {status}",
           f"HTTP {response[0]}, body {response[2][:160]!r}")
    return response


def ingest(args, bog, project, rows, size):
    body = "".join(json.dumps({"ts": stamp(second), "line": line}, separators=(",", ":")) + "\n"
                   for second, line in rows).encode()
    if len(body) != size:
        raise ValueError(f"project {project} fixture is {len(body)} bytes, expected {size}")
    request(args, bog, "POST", f"/projects/{project}/ingest", "writer", status=204,
            body=body, content_type="application/x-ndjson")


def search(key, value, *, end=None):
    fields = {"start": stamp(0), "key": key, "value": value}
    if end is not None:
        fields["end"] = stamp(end)
    return TIMELINE + "?" + urlencode(fields)


def html_page(response):
    media_type = header(response, "Content-Type").partition(";")[0].strip().lower()
    expect(media_type == "text/html", "an HTML response", f"Content-Type {media_type!r}")
    source = decode(response)
    page = Page(source)
    page.source = source
    return page


def visible(node):
    return not any(part.hidden() or part.attrs.get("aria-hidden") == "true" for part in node.ancestors())


def local_target(bog, source, target):
    url = urlsplit(urljoin(bog.base + source, target))
    origin = urlsplit(bog.base)
    return url.path if (url.scheme, url.netloc) == (origin.scheme, origin.netloc) else None


def label(node):
    return " ".join((node.attrs.get("aria-label") or (
        node.attrs.get("value") if node.tag == "input" else node.text) or "").split()).casefold()


def in_preview(node):
    ancestry = list(node.ancestors())
    return all(parent.tag != "details" or parent is node
               or any(part.tag == "summary" and part.parent is parent for part in ancestry)
               for parent in ancestry)


def in_context(node):
    for ancestor in node.ancestors():
        first = CONTEXT_LABEL.match(ancestor.text.lstrip())
        if first and first[1].casefold() != "match":
            return True
    return False


def projects_in(text):
    return {left or right for left, right in PROJECT_LABEL.findall(text)}


def project_badges(node, *, preview):
    if not visible(node):
        return set()
    text = node.preview if preview else node.text
    if text.strip() in PROJECTS:
        return {text.strip()}
    if preview and node.tag == "details":
        children = [part for part in node.parts if getattr(part, "tag", None) == "summary"]
    else:
        children = [part for part in node.parts if hasattr(part, "tag")]
    return set().union(*(project_badges(child, preview=preview) for child in children))


def raw_pattern(fixtures):
    return re.compile("|".join(map(re.escape, sorted(fixtures, key=len, reverse=True))))


def raw_lines(node, fixtures, *, preview=False):
    """Read complete decoded raw lines, including their internal whitespace."""
    if not visible(node):
        return []
    text = node.preview if preview else node.text
    found = [raw for line in text.splitlines() if (raw := RAW_LABEL.sub("", line)) in fixtures]
    nested = [raw for child in node.parts if hasattr(child, "tag") and (not preview or in_preview(child))
              for raw in raw_lines(child, fixtures, preview=preview)]
    if set(found) <= set(nested):
        return nested
    return found + [raw for raw in nested if raw not in found]


def timeline_rows(page, fixtures, wanted, *, report=False):
    """Associate each visible result heading with its own expandable content."""
    pattern = raw_pattern(fixtures)
    candidates = {}
    for node in page.nodes:
        if (node.tag not in ROW_TAGS or not visible(node) or in_context(node)
                or (not report and not in_preview(node))):
            continue
        text = node.text if report else node.preview
        metadata = pattern.sub("", text)
        if report:
            if CONTEXT_LABEL.match(metadata.lstrip()):
                continue
            context = CONTEXT_LABEL.search(metadata)
            if context:
                metadata = metadata[:context.start()]
        timestamps = STAMP.findall(metadata)
        if len(set(timestamps)) == 1:
            projects = projects_in(metadata) | project_badges(node, preview=not report)
            if projects or pattern.search(text):
                candidates[node] = (projects, timestamps[0])
    wrappers = {ancestor for node in candidates for ancestor in list(node.ancestors())[1:]}
    markers = [node for node in candidates if node not in wrappers]
    scopes = {}
    for marker in markers:
        for ancestor in marker.ancestors():
            scopes[ancestor] = scopes.get(ancestor, 0) + 1

    expect(len(markers) == len(wanted), f"exactly {len(wanted)} project timeline entries",
           f"{len(markers)} entries")
    entries = []
    for index, (marker, (project, second, raw)) in enumerate(zip(markers, wanted), 1):
        displayed, timestamp = candidates[marker]
        scope = marker
        for ancestor in list(marker.ancestors())[1:]:
            if scopes[ancestor] != 1 or ancestor.tag in {"body", "html", "document", "main", "form"}:
                break
            scope = ancestor
        if not displayed:
            displayed = (projects_in(pattern.sub("", scope.preview if not report else scope.text))
                         | project_badges(scope, preview=not report))
        expected_stamp = stamp(second)
        normalized = timestamp.replace(" ", "T", 1).replace("+00:00", "Z").replace(" UTC", "Z")
        normalized = re.sub(r"\.0+Z$", "Z", normalized)
        expect(displayed == {project} and normalized == expected_stamp,
               f"entry {index} to show project {project} and {expected_stamp}",
               f"projects {sorted(displayed)!r} and timestamp {timestamp!r}")
        shown = set(raw_lines(marker, fixtures, preview=not report))
        if not shown and not report:
            shown = set(raw_lines(scope, fixtures, preview=True))
        exact = set(raw_lines(scope, fixtures))
        if shown and not report:
            good = shown == {raw} and raw in exact
        else:
            # A heading may show a shortened preview. Distinguish its exact match
            # from any neighboring rows using the rendered match/context labels.
            labeled = marked_lines(scope, fixtures)
            neighbors = set(labeled.get("previous", []) + labeled.get("next", []))
            good = raw in exact and (labeled.get("match") == [raw] or
                                     ("match" not in labeled and exact - neighbors == {raw}))
        expect(good, f"entry {index} to show exact match line {raw!r}",
               repr(sorted(shown or exact)[:5]))
        entries.append(scope)
    return entries


def marked_lines(scope, fixtures):
    """Read exact raw lines following each visible Match or context label."""
    marked = {}
    matches = list(CONTEXT_LABEL.finditer(scope.text))
    for i, label_match in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(scope.text)
        body = scope.text[label_match.end():end]
        lines = [line for line in body.strip("\n").splitlines() if line in fixtures]
        if not lines and body.lstrip(" \t").splitlines():
            first = body.lstrip(" \t").splitlines()[0]
            if first in fixtures:
                lines = [first]
        key = label_match[1].casefold()
        key = {"before": "previous", "after": "next"}.get(key, key)
        marked.setdefault(key, []).extend(lines)
    return marked


def check_context(scope, fixtures, previous, match, following, fields=None):
    pieces = raw_lines(scope, fixtures)
    unique = list(dict.fromkeys(pieces))
    want = {previous, match, following}
    marked = marked_lines(scope, fixtures)
    correct_labels = (marked.get("previous", [previous]) == [previous]
                      and marked.get("next", [following]) == [following])
    expect(set(unique) == want and correct_labels
           and pieces.index(previous) < len(pieces) - 1 - pieces[::-1].index(following),
           f"{match!r} to show its immediate previous and next project lines {previous!r}, {following!r}",
           f"raw lines {unique[:8]!r}, labeled lines {marked!r}")
    if fields:
        metadata = " ".join(raw_pattern(fixtures).sub("", scope.text).split())
        expect(all(field_matches(metadata, name, value) for name, value in fields.items()),
               f"{match!r} to show OCSF fields {fields!r}", repr(metadata[:300]))


def check_absent(page, project, lines):
    text = html.unescape(page.source)
    labels = projects_in(page.root.text) | project_badges(page.root, preview=False)
    leaked = [line for line in lines if line in text or line in page.root.text]
    expect(not leaked and project not in labels, f"no project {project} labels or raw lines",
           f"project labels {sorted(labels)!r}, leaked lines {leaked[:3]!r}")


def report_form(bog, path, page, entries):
    forms = {node.attrs["id"]: node for node in page.nodes if node.tag == "form" and node.attrs.get("id")}
    controls = [node for node in page.nodes if node.tag in {"input", "button"} and visible(node)]
    targets = []
    for node in controls:
        kind = (node.attrs.get("type") or ("submit" if node.tag == "button" else "")).lower()
        form = owner(node, forms)
        if kind != "submit" or label(node) != "download incident report" or form is None or "disabled" in node.attrs:
            continue
        method = node.attrs.get("formmethod", form.attrs.get("method", "get")) or ""
        action = node.attrs.get("formaction", form.attrs.get("action", "")) or ""
        encoding = node.attrs.get("formenctype", form.attrs.get("enctype", "application/x-www-form-urlencoded"))
        if method.lower() == "post" and encoding == "application/x-www-form-urlencoded" and (
                local_target(bog, path, action) == REPORT):
            targets.append((form, node))
    expect(len(targets) == 1, f"one displayed download form submitting URL-encoded POST {REPORT}",
           f"{len(targets)} matching forms")
    form, submit = targets[0]
    fields, choices = [], []
    for node in controls:
        name, value = node.attrs.get("name"), node.attrs.get("value") or ""
        kind = (node.attrs.get("type") or "").lower()
        associated = owner(node, forms) is form
        if associated and name and "disabled" not in node.attrs and (kind == "hidden" or node is submit):
            fields.append((name, value))
        if kind == "checkbox":
            containing = [index for index, scope in enumerate(entries) if scope in node.ancestors()]
            if not associated and not containing:
                continue
            expect(associated and len(containing) == 1 and name and value and "disabled" not in node.attrs,
                   "an enabled report selection control for one timeline entry",
                   f"entries {containing!r}, control {node.attrs!r}")
            choices.append((containing[0], (name, value)))
    return fields, choices


def submit_report(args, bog, account, fields, *selections, status=200):
    return request(args, bog, "POST", REPORT, account, status=status, body=urlencode([*fields, *selections]),
                   content_type="application/x-www-form-urlencoded")


def attachment(response):
    expect(disposition(response) == ("attachment", "incident-report.html"),
           "an attachment named incident-report.html", repr(header(response, "Content-Disposition")))
    return html_page(response)
