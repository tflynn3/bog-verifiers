"""Recognize timeline results and details through HTML text and semantics."""

import json
import re
from html.parser import HTMLParser

from lib import expect

VOID = set("area base br col embed hr img input link meta param source track wbr".split())
DISCARD = set("head script style template noscript form nav".split())
ROWS = {"tr", "li", "summary", "article"}
BLOCKS = ROWS | {"div", "p", "pre", "section", "aside", "dt", "dd", "td", "th", "time", "button", "a"}
TIMESTAMP = re.compile(r"\b2026-01-02[T ](00:0[0-2]:\d{2})(?:\.0+)?(?:Z|\+00:00| UTC)?(?![\d.:+-])")
CONTEXT = re.compile(r"\b(?:context|(?:previous|next|adjacent|surrounding) (?:raw )?(?:row|line)s?)\b", re.I)
CONTEXT_BADGE = re.compile(r"(?:before|after|previous|next|(?:raw )?context(?: (?:before|after))?)", re.I)
SEQUENCE = re.compile(r"(?:\bseq=|/jobs/)([0-9]{3})(?![0-9])")


class Node:
    def __init__(self, tag, attrs, parent):
        self.tag, self.attrs, self.parent = tag, dict(attrs), parent
        self.parts = []
        self.raw = ""
        self.text = ""

    def ancestors(self):
        node = self
        while node is not None:
            yield node
            node = node.parent

    def children(self):
        return [part for part in self.parts if isinstance(part, Node)]

    def finish(self):
        raw, readable = [], []
        for part in self.parts:
            if isinstance(part, Node):
                part.finish()
                raw.append(part.raw)
                readable.append(f" {part.text} " if part.tag in BLOCKS else part.text)
            else:
                raw.append(part)
                readable.append(part)
        self.raw = "".join(raw)
        self.text = " ".join("".join(readable).split())


class Page(HTMLParser):
    def __init__(self, html, fixtures):
        super().__init__(convert_charrefs=True)
        self.root = Node("document", {}, None)
        self.stack = [self.root]
        self.nodes = []
        self.fixtures = {record["line"]: record["ts"] for record in fixtures}
        self.sequences = {match[1]: line for line in self.fixtures if (match := SEQUENCE.search(line))}
        self.raw_pattern = re.compile("|".join(map(re.escape, sorted(self.fixtures, key=len, reverse=True))))
        self.feed(html)
        self.close()
        self.root.finish()
        self.context = {scope for node in self.nodes if (scope := self.context_label(node)) is not None}
        self.matches = self.result_nodes()

    def handle_starttag(self, tag, attrs):
        parent = self.stack[-1]
        attributes = dict(attrs)
        hidden = (not isinstance(parent, Node) or tag in DISCARD or "hidden" in attributes or
                  attributes.get("aria-hidden") == "true" or
                  "data-verifier-invisible" in attributes or
                  re.search(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)\b",
                            attributes.get("style") or "", re.I))
        node = None if hidden else Node(tag, attrs, parent)
        if node is not None:
            parent.parts.append(node)
            self.nodes.append(node)
        if tag not in VOID:
            self.stack.append(node if node is not None else tag)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, 0, -1):
            entry = self.stack[index]
            if (entry.tag if isinstance(entry, Node) else entry) == tag:
                del self.stack[index:]
                return

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in VOID:
            self.handle_endtag(tag)

    def handle_data(self, data):
        if isinstance(self.stack[-1], Node):
            self.stack[-1].parts.append(data)

    @staticmethod
    def context_label(node):
        label = node.attrs.get("aria-label") or ""
        if CONTEXT.search(label):
            return node
        if node.tag in {"caption", "legend", "summary", "h2", "h3", "h4", "h5", "h6"} and CONTEXT.search(node.text):
            return node.parent
        if CONTEXT_BADGE.fullmatch(node.text.strip(" :")) or CONTEXT.fullmatch(node.text.strip(" :")):
            scope = next((ancestor for ancestor in node.ancestors() if ancestor.tag in ROWS | {"section", "aside"}), None)
            return scope or node.parent
        return None

    def raw_lines(self, node):
        return [line for line in node.raw.splitlines() if line in self.fixtures]

    def identity(self, node):
        raws = list(dict.fromkeys(self.raw_pattern.findall(node.text)))
        times = list(dict.fromkeys(match.group(1) for match in TIMESTAMP.finditer(node.text)))
        if len(raws) == 1 and len(times) <= 1:
            raw = raws[0]
            ts = "2026-01-02T" + times[0] + "Z" if times else self.fixtures[raw]
            return ts, raw
        if not raws and self.sequences:
            sequences = set(SEQUENCE.findall(node.text))
            if len(sequences) == 1 and (raw := self.sequences.get(next(iter(sequences)))):
                if len(times) <= 1:
                    ts = "2026-01-02T" + times[0] + "Z" if times else self.fixtures[raw]
                    return ts, raw
        if len(times) == 1 and not raws:
            return "2026-01-02T" + times[0] + "Z", None
        return None

    @staticmethod
    def summary(node):
        return next((child for child in node.children() if child.tag == "summary"), node)

    def result_nodes(self):
        sources = []
        for node in self.nodes:
            ancestors = list(node.ancestors())
            if any(ancestor in self.context or ancestor.tag == "dialog"
                   or ancestor.attrs.get("role") == "dialog" for ancestor in ancestors):
                continue
            if any(ancestor.tag == "details" and self.summary(ancestor) not in ancestors
                   for ancestor in ancestors[1:]):
                continue
            summary = self.summary(node)
            if self.identity(summary) is not None:
                sources.append(node)

        source_set = set(sources)
        innermost = [node for node in sources
                     if not any(child in source_set for child in node.children())]
        selected = {}
        for node in innermost:
            ancestors = [ancestor for ancestor in node.ancestors() if ancestor in source_set]
            structured = next((ancestor for ancestor in ancestors if ancestor.tag in ROWS or
                               ancestor.attrs.get("role") in {"row", "listitem"}), None)
            # Prefer a row wrapper with both the timestamp and raw preview. Never merge
            # siblings with the same timestamp merely because their timestamps agree.
            compact = next((ancestor for ancestor in ancestors
                            if ancestor.tag in BLOCKS and len(ancestor.children()) > 1
                            and sum(self.identity(child) is not None for child in ancestor.children()) == 2
                            and sorted(self.identity(child)[1] is None for child in ancestor.children()
                                       if self.identity(child) is not None) == [False, True]), None)
            owner = structured or compact or next((ancestor for ancestor in ancestors
                                                   if ancestor.tag in BLOCKS), node)
            selected[owner] = self.identity(self.summary(owner))
        # A malformed sibling in an actual result list is still a result.
        for node in list(selected):
            if node.tag in {"tr", "li", "article"} or node.attrs.get("role") in {"row", "listitem"}:
                for sibling in node.parent.children():
                    if (sibling.tag == node.tag and sibling not in self.context and
                            sibling not in selected and sibling.text and
                            not any(child.tag == "th" for child in sibling.children()) and
                            not re.match(r"^(?:no matches|(?:showing |\d).*\bmatches\b)", sibling.text, re.I)):
                        if not any(other in selected for other in sibling.children()):
                            selected[sibling] = self.identity(self.summary(sibling)) or (None, None)
        return [(node, selected[node]) for node in self.nodes if node in selected]

    def raw_locations(self, record):
        candidates = {node for node in self.nodes if record["line"] in self.raw_lines(node)}
        return [node for node in self.nodes if node in candidates
                and not any(child in candidates for child in node.children())]

    def detail_scope(self, record, fields):
        displays = self.raw_locations(record)
        for display in displays:
            for node in display.ancestors():
                if node.tag in {"body", "main", "document", "html"}:
                    break
                if sum(node in match.ancestors() for match, _ in self.matches) > 1:
                    break
                readable = self.raw_pattern.sub("", node.text)
                if all(field_matches(readable, name, value) for name, value in fields.items()):
                    return node
        return None

    def has_context(self, previous, selected, following):
        target = self.raw_locations(selected)
        locations = {}
        for line, timestamp in self.fixtures.items():
            record = {"ts": timestamp, "line": line}
            locations.update((node, record) for node in self.raw_locations(record))
        for display in target:
            for scope in display.ancestors():
                if scope.tag in {"body", "main", "html", "document"}:
                    break
                rows = []
                for node in self.nodes:
                    if node not in locations or scope not in node.ancestors():
                        continue
                    marked = any(ancestor in self.context for ancestor in node.ancestors()
                                 if ancestor is not scope and scope in ancestor.ancestors())
                    rows.append((locations[node], marked))
                for offset in range(len(rows) - 2):
                    if rows[offset:offset + 3] == [(previous, True), (selected, False), (following, True)]:
                        return True
        return False

    def check_details(self, record, fields):
        expect(self.detail_scope(record, fields) is not None,
               f"details for {record['ts']} to show exact raw {record['line']!r} and {fields!r}",
               repr(self.root.text[:500]))


def field_matches(text, field, value):
    labels = {"class_uid": "class uid", "user.name": "user name", "src_endpoint.ip": "source endpoint IP",
              "http_request.url.path": "URL path", "http_response.code": "response code"}
    for name in (field, labels[field]):
        if re.search(r'(?<![\w.])["\']?' + re.escape(name) + r'["\']?\s*(?:[:=]\s*|\s+)["\']?' +
                     re.escape(value) + r'(?![\w./%-])', text, re.I):
            return True

    # OCSF may be presented as a nested JSON object.
    if "." in field:
        for brace in re.finditer(r"\{", text):
            try:
                data, _ = json.JSONDecoder().raw_decode(text[brace.start():])
            except ValueError:
                continue
            for key in field.split("."):
                data = data.get(key) if isinstance(data, dict) else None
            if str(data) == value:
                return True
    return False


def rows_match(page, records, exact_raw=False):
    if len(page.matches) != len(records):
        return False
    for (node, (ts, raw)), record in zip(page.matches, records):
        if ts != record["ts"] or (raw is not None and raw != record["line"]):
            return False
        if exact_raw:
            scope = node.parent if node.tag == "summary" else node
            if not any(scope in display.ancestors() for display in page.raw_locations(record)):
                return False
    return True


def observed_rows(page):
    rows = [raw or ts or "<unrecognized row>" for _, (ts, raw) in page.matches]
    return f"{len(rows)} rows, {rows[:8]!r}"


def check_rows(page, records, *, exact_raw=False):
    expect(rows_match(page, records, exact_raw), f"exactly {len(records)} timeline matches in order "
           f"from {[record['line'] for record in records[:8]]!r}" +
           (" with exact raw text" if exact_raw else ""), observed_rows(page))


def check_text(page, pattern, expected):
    expect(any(re.search(pattern, node.text, re.I) and
               not any(re.search(pattern, child.text, re.I) for child in node.children())
               and not any(ancestor.tag == "details" and "open" not in ancestor.attrs
                           and page.summary(ancestor) not in set(node.ancestors())
                           for ancestor in node.ancestors())
               for node in page.nodes),
           expected, repr(page.root.text[:500]))
