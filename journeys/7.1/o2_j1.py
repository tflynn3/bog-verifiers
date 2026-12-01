"""Check exact typed pattern filters and per-search raw reconstruction counters."""

from decimal import Decimal, InvalidOperation

from common import (boot, check_rows, checkpoint, decode_rows, exchange, has_rows, ingest, phase,
                    stop, timestamp, url, watch_peak)
from lib import Bog, expect, run

ROUTE = "/patterns/rows"
LAG = "bog_patterns_lag_rows"
RAW_ROWS = "bog_pattern_query_raw_rows_total"
FULL_BLOCKS = "bog_pattern_query_full_blocks_total"


def gateway_row(i):
    ip = "203.0.113.7" if i in (17, 4096) else f"10.1.{i // 256}.{i % 256}"
    request = {31: "deadBEEF", 5000: "deadBEEF", 27: "deadbeef"}.get(i, f"a{i:08x}")
    line = (f"gateway finished ip={ip} proxy=203.0.113.7 request={request} span=deadBEEF "
            f"path=/api/{i % 257} bytes={200 + i % 8000}")
    return {"ts": timestamp(i // 2), "line": line}


def metrics(bog, deadline, *names):
    _, _, body = exchange(bog, deadline, "GET", "/metrics", call_timeout=4)
    try:
        lines = body.decode("utf-8").splitlines()
    except UnicodeError as exc:
        expect(False, "GET /metrics to return UTF-8 OpenMetrics", repr(exc))
    expect(lines and lines[-1] == "# EOF", "GET /metrics to end with OpenMetrics # EOF",
           repr(lines[-1])[:100] if lines else "empty body")
    samples = {name: [] for name in names}
    for line in lines:
        parts = line.split(maxsplit=2)
        if parts and parts[0] in samples:
            samples[parts[0]].append(parts[1] if len(parts) >= 2 else "")
    values = []
    for name in names:
        sample = samples[name]
        expected = f"GET /metrics to expose one nonnegative integral sample for {name}"
        expect(len(sample) == 1, expected, f"{len(sample)} samples")
        try:
            value = Decimal(sample[0])
        except InvalidOperation:
            expect(False, expected, repr(sample[0])[:100])
        expect(value.is_finite() and value >= 0 and value == value.to_integral_value(),
               expected, repr(sample[0])[:100])
        values.append(value)
    return tuple(values)


def identifier(value):
    return type(value) is int or isinstance(value, str) and bool(value)


def fields(entry, action):
    values = entry.get("fields")
    expect(isinstance(values, list) and all(isinstance(value, dict) for value in values),
           f"{action} to return a list of fields", repr(values)[:140])
    return values


def discover_fields(bog, deadline, original):
    action = "GET /patterns/rows for the first fixture row"
    path = url(ROUTE, start=timestamp(0), end=timestamp(1), limit=1)
    _, _, body = exchange(bog, deadline, "GET", path, call_timeout=4)
    entry, = check_rows(decode_rows(body, action), [original], action)
    pattern = entry.get("pattern")
    expect(identifier(pattern), f"{action} to report a pattern ID", repr(pattern)[:100])
    ids = {}
    for kind, value in (("ipv4", "10.1.0.0"), ("string", "a00000000")):
        matches = [field.get("id") for field in fields(entry, action)
                   if field.get("type") == kind and field.get("value") == value]
        expect(len(matches) == 1 and identifier(matches[0]),
               f"{action} to expose a field ID for {kind} value {value}", repr(matches)[:140])
        ids[kind] = matches[0]
    expect(ids["ipv4"] != ids["string"], f"{action} to return distinct IPv4 and string field IDs", repr(ids)[:140])
    return pattern, ids


def check_filter(bog, deadline, originals, pattern, field, kind, value, indices):
    action = f"GET /patterns/rows with {kind} eq {value}"
    path = url(ROUTE, start=timestamp(0), end=timestamp(5000), limit=10,
               pattern=pattern, field=field, op="eq", value=value)
    before_rows, before_blocks = metrics(bog, deadline, RAW_ROWS, FULL_BLOCKS)
    _, _, body = exchange(bog, deadline, "GET", path, call_timeout=4)
    after_rows, after_blocks = metrics(bog, deadline, RAW_ROWS, FULL_BLOCKS)
    rows = check_rows(decode_rows(body, action), [originals[i] for i in indices], action)
    for entry in rows:
        matching = [item for item in fields(entry, action) if item.get("id") == field]
        expect(entry.get("pattern") == pattern and len(matching) == 1 and matching[0].get("type") == kind
               and matching[0].get("value") == value,
               f"{action} to return the selected pattern and exact matching field value",
               f"pattern {entry.get('pattern')!r}, selected fields {repr(matching)[:120]}")
    raw_delta, block_delta = after_rows - before_rows, after_blocks - before_blocks
    expect(raw_delta == len(indices) and block_delta == 0,
           f"{action} to reconstruct {len(indices)} raw rows and unpack 0 full blocks",
           f"{raw_delta} raw rows and {block_delta} full blocks")


def journey(args, bog: Bog):
    originals = [gateway_row(i) for i in range(8192)]
    with watch_peak(bog):
        boot(args, bog)
        ingest(bog, phase(args, 12), originals)
        deadline = phase(args, 15)

        def learner_ready():
            lag, = metrics(bog, deadline, LAG)
            return lag == 0, f"{LAG}={lag}"

        checkpoint(bog, deadline,
                   lambda report: (has_rows(report, 8192) and report.get("ordinary_wal_retired") is True
                                   and type(report.get("packed_rows")) is int and report["packed_rows"] == 8192),
                   "within 15s GET /checkpointz to show rows=8192, ordinary_wal_retired=true and packed_rows=8192 "
                   "and GET /metrics to show bog_patterns_lag_rows=0",
                   call_timeout=4, extra=learner_ready)
        pattern, ids = discover_fields(bog, args.deadline, originals[0])
        for kind, value, indices in (
            ("ipv4", "203.0.113.7", (17, 4096)),
            ("ipv4", "203.0.113.8", ()),
            ("string", "deadBEEF", (31, 5000)),
            ("string", "DEADBEEF", ()),
        ):
            check_filter(bog, args.deadline, originals, pattern, ids[kind], kind, value, indices)
        exchange(bog, args.deadline, "DELETE", ROUTE, 405, call_timeout=4)
        exchange(bog, args.deadline, "POST", "/query", 405, call_timeout=4)
    stop(args, bog)


if __name__ == "__main__":
    run(journey, timeout=90)
