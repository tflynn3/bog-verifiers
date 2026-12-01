"""Measure inferred patterns and typed slots on the frozen Loghub fixture."""

import gzip
import json
import time
from collections import Counter, defaultdict
from pathlib import Path

from patterns import (bounds, exact_rows, exchange, ingest, matching_fields, originals, query,
                      records, serving, timestamp_key, wait_for, work_deadline)
from lib import Bog, run

ROUTE = "/patterns/rows"


def slot_score(records_by_time, pattern, references, kinds):
    counts = [Counter(), Counter()]
    for key, values in references.items():
        record = records_by_time.get(key)
        if record is None or record["pattern"] != pattern:
            continue
        for slot, (kind, value) in enumerate(zip(kinds, values)):
            counts[slot].update(matching_fields(record, kind, value))
    first, second = [{field for field, count in tally.items() if 10 * count >= 9 * len(references)}
                     for tally in counts]
    if first and second and len(first | second) >= 2:
        return 2
    return int(bool(first or second))


def score(rows, groups):
    by_pattern = defaultdict(set)
    for key, record in rows.items():
        by_pattern[record["pattern"]].add(key)

    patterns = slots = 0
    for references, kinds in groups:
        matches = Counter(rows[key]["pattern"] for key in references.keys() & rows.keys())
        for pattern, count in matches.items():
            if 10 * count >= 9 * len(references) and 10 * count >= 9 * len(by_pattern[pattern]):
                patterns += 1
                slots += slot_score(rows, pattern, references, kinds)
                break
    return patterns, slots


def journey(args, bog: Bog):
    with gzip.open(Path(args.corpus) / "bog-blackbox" / "fixture.json.gz", "rt", encoding="utf-8") as stream:
        fixture = json.load(stream)
    inputs = fixture["rows"]
    groups = [
        ({timestamp_key(inputs[int(i)]["ts"]): values for i, values in group["rows"].items()},
         [slot["type"] for slot in group["slots"]])
        for group in fixture["patterns"]
    ]
    windows = [(query(ROUTE, **bounds(i, i + 1000), limit=1000), originals(inputs[i:i + 1000]))
               for i in range(0, 8000, 1000)]

    with serving(args, bog) as healthy:
        deadline = min(work_deadline(args), healthy + 60)
        for start in range(0, len(inputs), 500):
            ingest(bog, deadline, inputs[start:start + 500])

        def sample():
            learned = {}
            for path, original in windows:
                status, _, body = exchange(bog, deadline, "GET", path)
                if status != 200:
                    return False, f"GET {path} returned HTTP {status}, body {body[:120]!r}"
                rows = records(body, "GET " + path, learned=True)
                exact_rows(rows, original, "GET " + path)
                learned.update(rows)
            patterns, slots = score(learned, groups)
            return (patterns >= 11 and slots >= 22,
                    f"{patterns}/12 patterns, {slots}/24 typed slots across {len(learned)} learned rows")

        wait_for(deadline, "eight HTTP 200 pattern windows and at least 11/12 patterns and 22/24 distinct "
                 "typed slots at the 90% thresholds within 60s of health", sample)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
