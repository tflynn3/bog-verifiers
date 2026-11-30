"""OpenMetrics text checks for Bog's capacity and latency metrics."""

import math
import re
import time
from decimal import Decimal, InvalidOperation
from email.message import Message

from checks import request
from lib import JourneyFailed, expect

HISTOGRAM = "bog_search_duration_seconds"
ROUTES = {"query", "events"}
RESULTS = {"match", "empty", "work_budget", "other"}
BOUNDS = {Decimal(text) for text in ("0.01", "0.1", "1", "5", "+Inf")}

NAME = r"[a-zA-Z_:][a-zA-Z_:0-9]*"
ESCAPED = r'(?:[^"\\\n]|\\[^\n])*'
LABEL = r'([a-zA-Z_][a-zA-Z_0-9]*)="(' + ESCAPED + r')"'
LABELS = r"\{(?:" + LABEL + r"(?:," + LABEL + r")*)?\}"
REAL = r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
NUMBER = rf"(?:{REAL}|(?i:[+-]?inf(?:inity)?|nan))"
SAMPLE = re.compile(
    rf"(?P<name>{NAME})(?P<labels>{LABELS})? (?P<value>{NUMBER})(?: (?P<ts>{REAL}))?"
    rf"(?: # (?P<exemplar>{LABELS}) {NUMBER}(?: {REAL})?)?"
)
METADATA = re.compile(rf"# (TYPE|UNIT|HELP) ({NAME}) (.*)")
TYPES = {"unknown", "gauge", "counter", "histogram", "gaugehistogram", "stateset", "info", "summary"}
ESCAPES = {"n": "\n", '"': '"', "\\": "\\"}


def label_set(text):
    labels = {}
    for key, value in re.findall(LABEL, text or ""):
        if key in labels:
            raise ValueError(f"duplicate label {key!r}")
        labels[key] = re.sub(r"\\(.)", lambda match: ESCAPES.get(match[1], match[0]), value)
    return tuple(sorted(labels.items()))


def number(text):
    value = Decimal(text)
    if value.is_finite() and ("." in text or "e" in text.lower()) and not math.isfinite(float(value)):
        raise ValueError(f"floating-point value out of range {text[:100]!r}")
    return value


def parse(body):
    expected = "GET /metrics to return valid OpenMetrics 1.0 text ending with '# EOF\\n'"
    expect((body == b"# EOF\n" or body.endswith(b"\n# EOF\n"))
           and b"\r" not in body and not body.startswith(b"\xef\xbb\xbf"),
           expected, f"first bytes {body[:50]!r}, last bytes {body[-50:]!r}")
    metadata = {}
    samples = {}
    try:
        for line in body.decode("utf-8").split("\n")[:-2]:
            if match := METADATA.fullmatch(line):
                field, name, value = match.groups()
                key = (field, name)
                if (key in metadata or (field == "TYPE" and value not in TYPES)
                        or (field == "UNIT" and value and re.fullmatch(r"[a-zA-Z_:0-9]+", value) is None)
                        or (field == "UNIT" and value and not name.endswith("_" + value))
                        or (field == "HELP" and re.fullmatch(ESCAPED, value) is None)):
                    raise ValueError(f"invalid or repeated metadata {line[:160]!r}")
                metadata[key] = value
                continue
            match = SAMPLE.fullmatch(line)
            if match is None:
                raise ValueError(f"invalid sample {line[:160]!r}")
            name, labels, value, timestamp, exemplar = (
                match[key] for key in ("name", "labels", "value", "ts", "exemplar")
            )
            label_set(exemplar)
            key = (label_set(labels), number(timestamp) if timestamp is not None else None)
            series = samples.setdefault(name, {})
            if key in series:
                raise ValueError(f"duplicate sample {line[:160]!r}")
            series[key] = number(value)
    except (ValueError, InvalidOperation) as exc:
        expect(False, expected, repr(exc))
    return metadata, samples


def scrape(bog, deadline, *, phase=""):
    headers, body = request(bog, deadline, "GET", "/metrics", 200, phase=phase)
    values = [value for name, value in headers if name.lower() == "content-type"]
    message = Message()
    if len(values) == 1:
        message["Content-Type"] = values[0]
    params = message.get_params() or []
    version = [value for name, value in params if name == "version"]
    charset = [value.lower() for name, value in params if name == "charset" and isinstance(value, str)]
    expect(message.get_content_type() == "application/openmetrics-text"
           and version == ["1.0.0"] and charset == ["utf-8"],
           "GET /metrics Content-Type application/openmetrics-text; version=1.0.0; charset=utf-8",
           repr(values))
    return parse(body)


def gauge(metrics, name, predicate, rule, phase):
    metadata, samples = metrics
    series = samples.get(name, {})
    expect(metadata.get(("TYPE", name)) == "gauge" and len(series) == 1 and next(iter(series))[0] == (),
           f"{phase} {name} to be one unlabeled OpenMetrics gauge",
           f"TYPE {metadata.get(('TYPE', name))!r}, samples {repr(series)[:160]}")
    value = next(iter(series.values()))
    expect(value.is_finite() and predicate(value), f"{phase} {name} {rule}", str(value))


def histogram(metrics, nonzero_pairs):
    metadata, samples = metrics
    family_type = metadata.get(("TYPE", HISTOGRAM))
    expect(family_type == "histogram", f"{HISTOGRAM} to have OpenMetrics TYPE histogram", repr(family_type))
    values = {}
    nonzero = {}
    for suffix in ("count", "sum", "bucket", "created"):
        for (label_items, _), value in samples.get(f"{HISTOGRAM}_{suffix}", {}).items():
            labels = dict(label_items)
            keys = {"route", "result", "le"} if suffix == "bucket" else {"route", "result"}
            route, result = labels.get("route"), labels.get("result")
            expect(labels.keys() == keys and route in ROUTES and result in RESULTS,
                   f"{HISTOGRAM}_{suffix} to have fixed route and result labels"
                   + (" plus le" if suffix == "bucket" else ""), repr(labels)[:180])
            key = (suffix, route, result, labels.get("le"))
            expect(key not in values, f"one {HISTOGRAM}_{suffix} value per label set", repr(labels))
            values[key] = value
            if suffix in {"count", "bucket"}:
                expect(value.is_finite() and value >= 0 and value == value.to_integral_value(),
                       f"{HISTOGRAM}_{suffix} {labels!r} to be a nonnegative integer", str(value))
            if suffix == "count" and value != 0:
                nonzero[route, result] = value
    expected = {pair: 1 for pair in nonzero_pairs}
    expect(nonzero == expected, f"nonzero {HISTOGRAM}_count values {expected!r}", repr(nonzero))
    return values


def match_empty_histogram(metrics):
    pairs = [(route, result) for route in ("query", "events") for result in ("match", "empty")]
    values = histogram(metrics, pairs)
    for (suffix, route, result, le), count in values.items():
        if suffix == "bucket" and (route, result) not in pairs:
            expect(count == 0, f"{HISTOGRAM} route={route!r} result={result!r} le={le!r} to have count 0",
                   str(count))
    for route, result in pairs:
        label = f"{HISTOGRAM} route={route!r} result={result!r}"
        total = values.get(("sum", route, result, None))
        expect(total is not None and 0 < float(total) < math.inf,
               f"{label} to have a finite positive sum", str(total))

        buckets = {}
        for (suffix, sample_route, sample_result, le), count in values.items():
            if (suffix, sample_route, sample_result) != ("bucket", route, result):
                continue
            expect(re.fullmatch(NUMBER, le) is not None, f"{label} le to be numeric", repr(le))
            try:
                bound = number(le)
            except (ValueError, InvalidOperation):
                expect(False, f"{label} le to be numeric", repr(le))
            expect(not bound.is_nan() and bound not in buckets and (bound != Decimal("+Inf") or le == "+Inf"),
                   f"{label} to have unique numeric buckets and use le=+Inf for infinity", repr(le))
            buckets[bound] = count
        expect(BOUNDS <= buckets.keys() and buckets[Decimal("+Inf")] == 1,
               f"{label} to have buckets at le=0.01, 0.1, 1, 5 and +Inf with +Inf=1", repr(buckets))
        bounds, counts = list(buckets), list(buckets.values())
        expect(bounds == sorted(bounds) and counts == sorted(counts),
               f"{label} to have cumulative buckets in ascending le order", repr(buckets))
    return values


def poll_metrics(bog, deadline, check):
    deadline = min(deadline, time.monotonic() + 5)
    while True:
        try:
            return check(scrape(bog, deadline))
        except JourneyFailed:
            remaining = deadline - time.monotonic()
            if remaining <= 0.05:
                raise
            time.sleep(0.05)
