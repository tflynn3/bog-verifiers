"""Follow advertised HTML controls and inspect timeline results and reports."""

import html
import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from lib import expect

journeys = Path(__file__).resolve().parents[1]
sys.path.extend([str(journeys / "3.1"), str(journeys / "3.0")])
from checks import Page as Document, decode, field_matches, owner, report_pieces
from markup import CONTEXT, CONTEXT_BADGE, Page as TimelinePage, observed_rows, rows_match


class Timeline(TimelinePage):
    @staticmethod
    def context_label(node):
        if CONTEXT.search(node.attrs.get("aria-label") or ""):
            return node
        if node.tag in {"caption", "legend", "summary", "h2", "h3", "h4", "h5", "h6"}:
            if CONTEXT.search(node.text):
                return node.parent if node.parent.tag in {"aside", "section", "table", "div", "fieldset"} else node
        if CONTEXT_BADGE.fullmatch(node.text.strip(" :")):
            return node.parent if node.parent.tag in {"div", "li", "tr", "p", "aside", "section"} else node
        return None


def usable(node):
    return "disabled" not in node.attrs and not any(
        ancestor.hidden() or ancestor.attrs.get("aria-hidden") == "true" for ancestor in node.ancestors()
    )


def local_path(bog, page_path, target):
    url = urlsplit(urljoin(bog.base + page_path, target))
    origin = urlsplit(bog.base)
    return url.path if (url.scheme, url.netloc) == (origin.scheme, origin.netloc) else None


def links(bog, path, response):
    return {
        local_path(bog, path, node.attrs["href"]): " ".join(node.text.split())
        for node in Document(decode(response)).nodes
        if node.tag == "a" and node.attrs.get("href") and usable(node)
    }


def controls(document, form):
    by_id = {node.attrs["id"]: node for node in document.nodes if node.tag == "form" and node.attrs.get("id")}
    return [node for node in document.nodes
            if node.tag in {"input", "select", "textarea", "button"} and owner(node, by_id) is form
            and "disabled" not in node.attrs]


def search_fields(bog, path, response, filters):
    document = Document(decode(response))
    for form in document.nodes:
        if form.tag != "form" or (form.attrs.get("method") or "get").lower() != "get":
            continue
        if local_path(bog, path, form.attrs.get("action") or "") != path or not usable(form):
            continue
        fields = controls(document, form)
        names = {node.attrs.get("name") for node in fields if usable(node)
                 and node.tag in {"input", "select", "textarea"}
                 and node.attrs.get("type", "").lower() != "hidden" and "readonly" not in node.attrs}
        submit = any((node.attrs.get("type") or ("submit" if node.tag == "button" else "")).lower() == "submit"
                     and (node.attrs.get("formmethod") or "get").lower() == "get"
                     and local_path(bog, path, node.attrs.get("formaction") or "") == path
                     and usable(node) for node in fields)
        if filters.keys() <= names and submit:
            return path, filters
    expect(False, f"an enabled GET form for {path} with fields {list(filters)!r}",
           "no matching form")


def report_fields(bog, searched_path, response, report_path):
    document = Document(decode(response))
    for form in document.nodes:
        if form.tag != "form" or not usable(form):
            continue
        fields = controls(document, form)
        for submit in fields:
            action = submit.attrs.get("formaction", form.attrs.get("action")) or ""
            method = submit.attrs.get("formmethod", form.attrs.get("method")) or ""
            if local_path(bog, searched_path, action) != report_path or method.lower() != "post":
                continue
            kind = (submit.attrs.get("type") or ("submit" if submit.tag == "button" else "")).lower()
            if kind != "submit" or not usable(submit):
                continue
            selection = [node for node in fields if node.tag == "input" and node.attrs.get("name") and usable(node)
                         and node.attrs.get("type", "").lower() == "checkbox"]
            expect(len(selection) == 1 and selection[0].attrs.get("name") and selection[0].attrs.get("value"),
                   "one selectable timeline row with a submitted name and value",
                   f"{len(selection)} selectable rows")
            chosen = selection[0]
            submitted = [(node.attrs["name"], node.attrs.get("value") or "") for node in fields
                         if node.attrs.get("name") and (node in (chosen, submit)
                            or node.tag == "input" and node.attrs.get("type", "").lower() == "hidden")]
            return submitted
    expect(False, f"an advertised POST form for {report_path}", "no matching submit control")


def timeline_matches(page, matches):
    return rows_match(page, matches, exact_raw=True)


def check_timeline(response, fixtures, matches, context, foreign):
    source = decode(response)
    page = Timeline(source, fixtures)
    expect(timeline_matches(page, matches),
           f"exact timeline matches {[record['line'] for record in matches]!r} in order",
           observed_rows(page))
    if context is not None:
        locations = page.raw_locations(context)
        expect(any(ancestor in page.context for node in locations for ancestor in node.ancestors()),
               f"timeline context to contain {context['line']!r}", repr(page.root.text[:400]))
    expect(foreign["line"] not in html.unescape(source), "timeline to omit project b's line",
           repr(page.root.text[:400]))


def check_report(response, match, context, foreign):
    source = decode(response)
    document = Document(source)
    rendered = document.root.text
    selected, adjacent = match["line"], context["line"]
    pieces = report_pieces(rendered, {selected, adjacent, foreign["line"]})
    matches = [raw for label, raw in zip(pieces, pieces[1:]) if label == "Match"]
    contextual = any(
        re.search(r"\b(?:next|following|context)\b", " ".join(node.text.replace(adjacent, "").split()), re.I)
        and adjacent in node.text and selected not in node.text
        and node.tag not in {"html", "body", "main", "document"}
        for node in document.nodes
    )
    expect(pieces.count("Match") == 1 and matches == [selected] and contextual,
           "one exact selected SSH match and A2 as its following context", repr(pieces[:12]))
    expect(foreign["line"] not in html.unescape(source), "the report to omit project b's line",
           repr(rendered[:400]))
    metadata = " ".join(rendered.replace(selected, "").replace(adjacent, "").split())
    expect(match["ts"] in metadata and field_matches(metadata, "class_uid", "3002"),
           "the report to include the selected timestamp and OCSF class UID 3002", repr(metadata[:400]))
