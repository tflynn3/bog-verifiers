"""Inspect the rendered text and HTML controls exposed by the Patterns page."""

import re
import sys
from urllib.parse import urljoin, urlsplit

from patterns import JOURNEYS
sys.path.append(str(JOURNEYS / "3.1"))
from checks import Page, decode, owner
from lib import expect

INFERRED = re.compile(r"\binferred\b", re.I)
INTEGER = re.compile(r"\binteger\b", re.I)
RAW_PREFIX = re.compile(r"(?:dispatch job=|storage device=/dev/disk/by-id/|"
                        r"\b10\.1\.\d{1,3}\.\d{1,3} GET /v1/artifacts/)[0-9a-f]{64}(?![0-9a-f])")


def visible(node):
    return all(not parent.hidden() and parent.attrs.get("aria-hidden") != "true"
               for parent in node.ancestors())


def paths_match(base, origin, target, wanted):
    current, resolved = urlsplit(base), urlsplit(urljoin(base + origin, target))
    return (resolved.scheme, resolved.netloc, resolved.path) == (current.scheme, current.netloc, wanted)


def check_link(bog, response):
    page = Page(decode(response))
    expect(any(node.tag == "a" and node.attrs.get("href") and visible(node)
               and paths_match(bog.base, "/", node.attrs["href"], "/patterns") for node in page.nodes),
           "GET / to show a link to /patterns", "no visible local link to /patterns")


def attribute_text(node):
    return " ".join(node.attrs.get(name) or "" for name in ("label", "aria-label", "title"))


def label_text(node, control):
    if node is control or not visible(node):
        return ""
    return " ".join(part if isinstance(part, str) else label_text(part, control) for part in node.parts)


def field_label(page, control):
    labels = [attribute_text(control)]
    references = set((control.attrs.get("aria-labelledby") or "").split())
    references.update((control.attrs.get("aria-describedby") or "").split())
    for node in page.nodes:
        if not visible(node):
            continue
        linked = node.attrs.get("id") in references
        label = node.tag == "label" and (node in control.ancestors() or
                (node.attrs.get("for") and node.attrs["for"] == control.attrs.get("id")))
        if label or linked:
            labels.append(label_text(node, control))
    return " ".join(labels)


def selected_label(page, field, field_id):
    if field.tag == "input" and field.attrs.get("value") == str(field_id):
        return attribute_text(field)
    if field.tag != "select":
        return None
    options = [node for node in page.nodes if node.tag == "option" and visible(node)
               and next((p for p in node.ancestors() if p.tag == "select"), None) is field]
    explicit = [node for node in options if "selected" in node.attrs]
    selected = explicit[-1:] or options[:1]
    for node in selected:
        if node.attrs.get("value", node.text.strip()) == str(field_id) and "disabled" not in node.attrs:
            groups = [attribute_text(p) for p in node.ancestors() if p.tag == "optgroup"]
            return " ".join([node.text, attribute_text(node), *groups])
    return None


def inferred_form(bog, path, page, field_id=None):
    forms = [node for node in page.nodes if node.tag == "form" and visible(node)]
    by_id = {node.attrs["id"]: node for node in forms if node.attrs.get("id")}
    for form in forms:
        action = form.attrs.get("action") or path
        if (form.attrs.get("method") or "get").lower() != "get" or not paths_match(bog.base, path, action, path):
            continue
        controls = [node for node in page.nodes if node.tag in {"input", "select", "textarea"}
                    and owner(node, by_id) is form and visible(node) and "disabled" not in node.attrs
                    and (node.attrs.get("type") or "").lower() != "hidden"]
        if not {"field", "op", "value"} <= {node.attrs.get("name") for node in controls}:
            continue
        for control in controls:
            if control.attrs.get("name") != "field":
                continue
            label = field_label(page, control)
            if field_id is None:
                if INFERRED.search(" ".join((form.text, attribute_text(form), label, control.text))):
                    return True
                continue
            selected = selected_label(page, control, field_id)
            if selected is not None:
                selection = f"{label} {selected}"
                if INTEGER.search(selection) and INFERRED.search(f"{selection} {form.text} {attribute_text(form)}"):
                    return True
    return False


def check_filtered_page(bog, response, field_id, wanted):
    page = Page(decode(response))
    expect(inferred_form(bog, "/patterns", page, field_id),
           f"GET /patterns to show inferred integer field {field_id!r} selected",
           "no selected field with that ID and inferred integer labeling")
    rendered = page.root.text
    full_lines = [line.strip() for line in rendered.splitlines()]
    prefixes = list(RAW_PREFIX.finditer(rendered))
    expect(full_lines.count(wanted) == 1 and len(prefixes) == 1,
           f"GET /patterns to show exactly one original result line {wanted!r}",
           f"{full_lines.count(wanted)} exact copies and {len(prefixes)} displayed log lines")
    for item in reversed(page.nodes):
        if item.tag not in {"li", "tr"} or not visible(item) or wanted not in item.text:
            continue
        siblings = [
            node for node in page.nodes
            if node.parent is item.parent and node.tag == item.tag and visible(node)
            and (node is item or node.tag == "li"
                 or any(getattr(part, "tag", None) == "td" for part in node.parts))
        ]
        expect(len(siblings) == 1, "GET /patterns to show only one result in its result list or table",
               f"{len(siblings)} items alongside the matching line")
        break
