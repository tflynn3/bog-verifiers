"""Inspect public pattern findings and their expandable examples in HTML."""

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urljoin, urlsplit

from shared import CHANGES, TIMELINE, stamp
from checks import BLOCK, Page, decode, header
from lib import expect

TIME = re.compile(r"\b(\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?"
                  r"(Z|[+-]\d\d:\d\d| UTC)?(?![\w.])")
KIND = re.compile(r"^\s*(New|Rising)(?=$|\s|[:|–—-])", re.I)
PAGE_CONTAINERS = {"document", "html", "body", "main", "nav", "form", "footer"}
RESULT_ITEMS = {"article", "tr", "li"}
FIELD_LABELS = {
    "class_uid": r"class[ _]uid",
    "http_request.http_method": r"(?:HTTP |request )?method",
    "http_request.url.path": r"(?:URL |request )?path",
    "http_response.code": r"(?:(?:HTTP )?response |HTTP |status )?code|(?:HTTP )?status",
    "src_endpoint.ip": r"source(?: endpoint)? IP(?: address)?|source address",
}


@dataclass(frozen=True)
class Finding:
    shape: str
    kind: str
    totals: tuple
    projects: tuple  # (project ID, baseline count, incident count, first incident offset)
    alternative_labels: tuple = ()


def page(response):
    media = header(response, "Content-Type").partition(";")[0].strip().lower()
    expect(media == "text/html", "an HTML response", f"Content-Type {media!r}")
    return Page(decode(response))


def visible(node):
    return all(not parent.hidden() and parent.attrs.get("aria-hidden") != "true" for parent in node.ancestors())


def compact(text):
    return " ".join(text.split())


def follow_changes(bog, response):
    origin = urlsplit(bog.base)
    for node in page(response).nodes:
        href = node.attrs.get("href")
        if node.tag == "a" and href and visible(node) and compact(node.text).casefold() == "pattern changes":
            target = urlsplit(urljoin(bog.base + TIMELINE, href))
            if (target.scheme, target.netloc, target.path) == (origin.scheme, origin.netloc, CHANGES):
                return target.path
    expect(False, f"the shared Incident timeline to link Pattern changes to {CHANGES}", "no matching local link")


def timestamps(text):
    values = []
    for second, fraction, zone in TIME.findall(text):
        try:
            value = datetime.fromisoformat(second + (zone if zone.startswith(("+", "-")) else "+00:00"))
            utc = value.astimezone(timezone.utc).isoformat().removesuffix("+00:00")
        except (ValueError, OverflowError):
            continue
        fractional = fraction.rstrip("0")
        values.append(utc + ("." + fractional if fractional else "") + "Z")
    return list(dict.fromkeys(values))


def counts(text, *, project=None):
    """Read labeled counts, an explicit pair, or separate table cells in window order."""
    text = TIME.sub("", text)
    labeled = []
    for name in ("baseline", "incident"):
        label = rf"\b{name}(?:\s+(?:matches|count|total))?\b(?!\s+(?:first|sighting))"
        match = re.search(label + r"\s*[:=]?\s*([0-9]{1,10})\b", text, re.I)
        if not match:
            match = re.search(r"\b([0-9]{1,10})\s+" + label, text, re.I)
        if match:
            labeled.append(int(match[1]))
    if len(labeled) == 2:
        return tuple(labeled)
    pair = re.search(r"(?<![\w/])([0-9]{1,10})\s*/\s*([0-9]{1,10})(?![\w/])", text)
    if pair:
        return tuple(map(int, pair.groups()))
    cells = [int(cell.strip()) for cell in text.splitlines() if re.fullmatch(r"\s*[0-9]{1,10}\s*", cell)]
    if len(cells) == 2:
        return tuple(cells)
    if project:
        match = re.search(rf"\b{re.escape(project)}\s*:?\s+([0-9]{{1,10}})\s+([0-9]{{1,10}})(?=\s|$)", text)
        if match:
            return tuple(map(int, match.groups()))
    return None


def project_ids(text, projects):
    return [project for project in projects if re.search(rf"(?<![\w./-]){re.escape(project)}(?![\w./-])", text)]


def descendants(document, root):
    return [node for node in document.nodes if root in node.ancestors() and visible(node)]


def contributions(document, finding, badge, projects):
    """Read the smallest project records, in the order the response displays them."""
    records = {}
    covered = {finding, *badge.ancestors()}
    for node in reversed(descendants(document, finding)):
        if node in covered:
            continue
        ids = project_ids(node.text, projects)
        times = timestamps(node.text)
        if len(ids) != 1 or len(times) != 1:
            continue
        project = ids[0]
        if node.tag != "tr" and not re.match(rf"\s*(?:Project\s*:?\s+)?{re.escape(project)}\b", node.text, re.I):
            continue
        pair = counts(node.text, project=project)
        if pair is not None:
            records[node] = (project, *pair, times[0])
            covered.update(node.ancestors())
    return [(node, records[node]) for node in reversed(records)]


def finding_scopes(document, projects):
    """Locate individual result cards or rows using each visible New/Rising label."""
    badges = {}
    owners = {}
    for node in reversed(document.nodes):
        match = KIND.match(node.text) if node not in owners and visible(node) else None
        if match:
            badges[node] = match[1].title()
            for ancestor in node.ancestors():
                owners.setdefault(ancestor, []).append(node)

    findings = {}
    for badge, kind in badges.items():
        if (badge.tag in {"h2", "h3", "h4"}
                and re.fullmatch(r"(?:New|Rising)(?: (?:patterns|findings))?", compact(badge.text), re.I)):
            section = badge.parent
            if section.tag not in PAGE_CONTAINERS and len(owners[section]) == 1:
                cards = {node: (kind, badge) for node in descendants(document, section)
                         if node.tag in RESULT_ITEMS and timestamps(node.text) and counts(node.text) is not None
                         and contributions(document, node, badge, projects)}
                if cards:
                    findings.update(cards)
                    continue
        for node in badge.ancestors():
            if node.tag in PAGE_CONTAINERS or len(owners[node]) != 1:
                break
            if timestamps(node.text) and counts(node.text) is not None:
                # The rest of the card may hold a table or expandable examples.
                for parent in node.ancestors():
                    if parent.tag in PAGE_CONTAINERS or len(owners[parent]) != 1:
                        break
                    node = parent
                    if parent.tag in RESULT_ITEMS:
                        break
                findings[node] = (kind, badge)
                break
    return findings


def text_without(node, omitted):
    if node in omitted or not visible(node):
        return ""
    chunks = []
    for part in node.parts:
        if isinstance(part, str):
            chunks.append(part)
        elif part.tag == "br":
            chunks.append("\n")
        else:
            text = text_without(part, omitted)
            chunks.append(f"\n{text}\n" if part.tag in BLOCK else text)
    return "".join(chunks)


def check_findings(response, projects, wanted, *, require_first_project=False):
    document = page(response)
    scopes = finding_scopes(document, projects)
    additional = {
        peer for node in scopes if node.tag in RESULT_ITEMS for peer in node.parent.parts
        if getattr(peer, "tag", None) == node.tag and peer not in scopes and visible(peer)
        and timestamps(peer.text) and counts(peer.text) is not None
    }
    observed_items = [compact(node.preview)[:130] for node in (*scopes, *additional)]
    expect(len(observed_items) == len(wanted) and not additional, f"exactly {len(wanted)} classified findings",
           f"{len(observed_items)} findings with summaries {observed_items!r}")
    matched = {}
    for spec in wanted:
        labels = (spec.shape, *spec.alternative_labels)
        matches = [node for node in scopes if any(label.casefold() in compact(node.preview).casefold() for label in labels)]
        expect(len(matches) == 1, f"one finding for {spec.shape!r}", f"{len(matches)} matching findings")
        node = matches[0]
        expect(node not in matched.values(), "different findings for the two log shapes", "one result matched both")
        kind, badge = scopes[node]
        records = contributions(document, node, badge, projects)
        expected_projects = [(project, base, incident, stamp(first)) for project, base, incident, first in spec.projects]
        actual_projects = [record for _, record in records]
        expect(actual_projects == expected_projects, f"{spec.shape!r} project counts and first times {expected_projects!r}",
               repr(actual_projects))

        omitted = {record for record, _ in records}
        for detail in descendants(document, node):
            if (detail.tag == "details" and detail not in badge.ancestors()
                    and any(part.tag == "pre" for part in descendants(document, detail))):
                omitted.add(detail)
        summary = text_without(node, omitted)
        totals = counts(summary)
        expect((kind, totals) == (spec.kind, spec.totals), f"{spec.shape!r} to be {spec.kind} with totals {spec.totals}",
               f"{kind} with totals {totals}")
        project, _, _, first = expected_projects[0]
        times = timestamps(summary)
        first_projects = project_ids(summary, projects)
        project_matches = first_projects == [project] or (not require_first_project and not first_projects)
        expect(times == [first] and project_matches, f"{spec.shape!r} first incident at {project} {first}",
               f"summary projects {first_projects!r} and timestamps {times!r}")
        matched[spec.shape] = node
    return matched


def field_matches(text, field, value):
    label = rf"(?:{re.escape(field)}|{FIELD_LABELS[field]})"
    if re.search(rf"(?<![\w.])[\"']?(?i:{label})[\"']?\s*(?:[:=]\s*|\s+)[\"']?"
                 rf"{re.escape(value)}(?=$|[\s\"',;)\]}}])", text):
        return True
    for brace in re.finditer(r"\{", text):
        try:
            event, _ = json.JSONDecoder().raw_decode(text[brace.start():])
        except (ValueError, RecursionError):
            continue
        for key in field.split("."):
            event = event.get(key) if isinstance(event, dict) else None
        if str(event) == value:
            return True
    return False


def check_examples(finding, wanted, fixture_lines, projects):
    # A native details/summary control exposes its subtree when expanded. The
    # findings page supplies the raw text and projections in that subtree.
    nodes = []
    pending = [finding]
    while pending:
        node = pending.pop()
        if visible(node):
            nodes.append(node)
            pending.extend(part for part in reversed(node.parts) if not isinstance(part, str))
    details = {node for node in nodes if node.tag == "details"}
    raw_nodes = [node for node in nodes if node.text in fixture_lines
                 and not any(getattr(part, "text", None) == node.text for part in node.parts)
                 and not any(parent.tag == "summary" for parent in node.ancestors())]
    raw_text = [node.text for node in raw_nodes]
    expect(sorted(raw_text) == sorted(raw for raw, _ in wanted.values()),
           "exactly the earliest raw example from each contributing project", repr(raw_text))
    by_raw = {node.text: node for node in raw_nodes}
    for project, (raw, fields) in wanted.items():
        node = by_raw[raw]
        expandable = next((parent for parent in node.ancestors() if parent in details), None)
        expect(expandable, f"an expandable raw example for {project}", "raw line outside a details control")
        scopes = []
        for parent in node.ancestors():
            if parent is finding.parent or any(other != raw and other in parent.text for other in raw_text):
                break
            if project_ids(parent.text, projects) == [project]:
                scopes.append(parent.text.replace(raw, "", 1))
        expect(scopes, f"the exact raw example {raw!r} to belong to {project}", "no matching project in the example")
        metadata = scopes[-1]
        if fields is None:
            expect("No OCSF projection" in compact(metadata), f"{project} example labeled No OCSF projection", repr(compact(metadata)[:160]))
        else:
            for field, value in fields.items():
                expect(field_matches(metadata, field, value), f"{project} example with OCSF {field}={value}",
                       repr(compact(metadata)[:240]))
