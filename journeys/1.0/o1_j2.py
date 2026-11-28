"""Require a bounded, compressed checkpoint and walk the recovered rows."""

import re
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, run
from checks import (ALLOCATED, NDJSON, RATIO, StatusBrowser, allocated_bytes, byte_count,
                    deadline, match_rows, remaining, serving, wait_status)

COUNT = 36_864
BATCH = 6_144
MAX_ALLOCATED = 12_582_912
START = "2026-01-02T00:00:00.000Z"
END = "2026-01-02T00:00:37Z"
TEMPLATES = (
    "api INFO request={i} GET /v1/items/{p}",
    "worker WARN job={i} queue=mail attempt={a}",
    "access src=192.0.2.{p} GET /docs/{p} 200",
    "access src=198.51.100.{p} POST /cart/{p} 503",
    "kernel WARN dev=vd{a} block={i} io_retry",
    "sshd INFO session={i} peer=203.0.113.{p} opened",
)


def row(i):
    second, millisecond = divmod(i, 1000)
    stamp = f"2026-01-02T00:00:{second:02d}.{millisecond:03d}Z"
    message = TEMPLATES[i % 6].format(i=i, p=1 + i % 254, a=i % 4)
    parts = [f"{stamp} {message} context="]
    length = len(parts[0])
    j = 0
    while length < 468:
        state = "retry" if (i + j) % 3 == 0 else "ok"
        hop = f" hop={j} peer=10.0.{(i + j) % 31}.{1 + (i + 7 * j) % 254} route=/svc/{(i + j) % 83} state={state}"
        parts.append(hop)
        length += len(hop)
        j += 1
    return stamp, "".join(parts)[:468]


def ingest(bog, until):
    total = 0
    for first in range(0, COUNT, BATCH):
        body = bytearray()
        for i in range(first, first + BATCH):
            stamp, line = row(i)
            encoded = f'{{"ts":"{stamp}","line":"{line}"}}\n'.encode("ascii")
            if len(encoded) != 512:
                raise RuntimeError(f"fixture row {i} has {len(encoded)} bytes, expected 512")
            body.extend(encoded)
        total += len(body)
        expected = f"POST /ingest batch {first // BATCH + 1} to return HTTP 204 within the 25s ingest window"
        status, _, response = bog.request("POST", "/ingest", bytes(body), NDJSON, timeout=remaining(until, expected))
        expect(status == 204, expected, f"HTTP {status} with body {response[:80]!r}")
        remaining(until, expected)
    if total != 18_874_368:
        raise RuntimeError(f"fixture has {total} bytes, expected 18874368")


def checkpoint(browser, bog, until, previous=None):
    expected = (f"Database status to show a compression ratio of at least 1.50 and allocation "
                f"matching du at or below {MAX_ALLOCATED} bytes")
    if previous is not None:
        expected += f" after restart with the same displayed ratio {previous!r}"

    def check(fields):
        ratio = fields.get(RATIO)
        number = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*(?:[x×]|:\s*1)?", ratio or "")
        expect(number and Decimal(number[1]) >= Decimal("1.50"),
               f"{RATIO} to be at least 1.50", repr(ratio))
        if previous is not None:
            expect(ratio == previous, f"{RATIO} to still read {previous!r}", repr(ratio))
        disk = allocated_bytes(bog, until)
        displayed = fields.get(ALLOCATED)
        expect(byte_count(displayed) == disk and disk <= MAX_ALLOCATED,
               f"{ALLOCATED} to agree with du and be at most {MAX_ALLOCATED}",
               f"UI {displayed!r}, du {disk} bytes")
        return ratio

    return wait_status(browser, until, expected, check)


def walk(bog, until):
    cursor = None
    seen = 0
    while True:
        expected = f"GET /query after {seen} rows to return HTTP 200 within the 35s recovery window"
        status, headers, body = bog.query_response(
            START, END, limit=1000, page=1 if cursor is None else None, cursor=cursor,
            timeout=remaining(until, expected),
        )
        expect(status == 200, expected, f"HTTP {status} with body {body[:80]!r}")
        seen = match_rows(body, seen, COUNT, row)
        remaining(until, "the post-restart UI checks and query walk to finish within 35s")
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        if cursor is None:
            break
        expect(bool(cursor), "Bog-Next-Cursor to contain a continuation token", "an empty header")
    expect(seen == COUNT, f"the query walk to return exactly {COUNT} rows", f"{seen} rows")


def journey(args, bog: Bog):
    with serving(args, bog, check_memory=True):
        ingest(bog, deadline(args, 25))
        until = deadline(args, 25)
        with StatusBrowser(args, bog, until) as browser:
            ratio = checkpoint(browser, bog, until)

    bog.port = free_port()
    with serving(args, bog, check_memory=True):
        until = deadline(args, 35)
        with StatusBrowser(args, bog, until) as browser:
            checkpoint(browser, bog, until, ratio)
            walk(bog, until)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
