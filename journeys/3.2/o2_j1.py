"""Apply mapping changes to checkpointed and recent acknowledged history."""

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import expect_search, mapping, ndjson, request, serving, time_budget, write_rules

BATCH_ROWS = 6_144
BATCH_COUNT = 6
HISTORY_ROWS = BATCH_ROWS * BATCH_COUNT
HTTP_SECONDS = 3
TEMPLATES = (
    "app worker=queue job={i} action=retry delay_ms={j}",
    "access ip=192.0.2.{j} method=GET path=/orders/{i} code=200",
    "kernel host=node-{j} iface=eth0 link=up seq={i}",
)


def history_row(index):
    second, millisecond = divmod(index, 1_000)
    line = "gate allow ana" if index == 0 else TEMPLATES[index % 3].format(i=index, j=1 + index % 254)
    return {"ts": f"2026-01-02T00:00:{second:02d}.{millisecond:03d}Z", "line": line.ljust(468)}


def seed_history(bog, deadline):
    expected = "six 6,144-row ingest batches to be acknowledged within 25s"
    ingest_deadline = min(deadline, time.monotonic() + 25)
    for batch in range(BATCH_COUNT):
        offset = batch * BATCH_ROWS
        body = ndjson(history_row(index) for index in range(offset, offset + BATCH_ROWS))
        request(bog, ingest_deadline, HTTP_SECONDS, "POST", "/ingest", 204,
                label=f"POST /ingest history batch {batch + 1}", body=body)
    time_budget(ingest_deadline, 25, expected)


def checkpoint_rows(bog, deadline):
    _, body = request(bog, deadline, HTTP_SECONDS, "GET", "/checkpointz", 200)
    try:
        state = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, "GET /checkpointz to return a JSON object with an integer rows field", repr(exc))
    rows = state.get("rows") if isinstance(state, dict) else None
    expect(type(rows) is int, "GET /checkpointz to report an integer rows field", repr(rows)[:100])
    return rows


def wait_for_checkpoint(bog, deadline):
    expected = f"GET /checkpointz to report rows={HISTORY_ROWS} within 20s"
    checkpoint_deadline = min(deadline, time.monotonic() + 20)
    observed = "no checkpoint response"
    while time.monotonic() < checkpoint_deadline:
        rows = checkpoint_rows(bog, checkpoint_deadline)
        if rows == HISTORY_ROWS and time.monotonic() <= checkpoint_deadline:
            return
        observed = f"rows={rows} in the last response"
        time.sleep(max(0, min(0.05, checkpoint_deadline - time.monotonic())))
    expect(False, expected, observed)


def journey(args, bog: Bog):
    gate_rows = [history_row(0), {"ts": "2026-01-02T00:00:50Z", "line": "gate allow ana"}]
    class_filter = {"class_uid": 3002}
    accepted = {**class_filter, "user.name": "ana", "status_id": 1}
    failed = {**accepted, "status_id": 2}
    with serving(args, bog, 12, HTTP_SECONDS) as deadline:
        seed_history(bog, deadline)
        wait_for_checkpoint(bog, deadline)
        request(bog, deadline, HTTP_SECONDS, "POST", "/ingest", 204, body=ndjson(gate_rows[1:]))
        rows = checkpoint_rows(bog, deadline)
        expect(rows == HISTORY_ROWS, f"checkpoint rows to stay at {HISTORY_ROWS} after the recent ingest",
               f"rows={rows}")
        expect_search(bog, deadline, HTTP_SECONDS, "events", [], filters=class_filter)

    rules = Path(args.workdir) / "rules.json"
    bog.extra_args.extend(("-ocsf-mappings", str(rules)))
    for fields in (accepted, failed):
        status = fields["status_id"]
        write_rules(rules, mapping(r"^gate allow (?P<u>[^ ]+) *$", 3002, {"user.name": "${u}", "status_id": status}))
        with serving(args, bog, 12, HTTP_SECONDS) as deadline:
            if status == 2:
                expect_search(bog, deadline, HTTP_SECONDS, "events", [], filters=accepted)
            expect_search(bog, deadline, HTTP_SECONDS, "events", gate_rows, filters=fields, event_fields=fields)
            expect_search(bog, deadline, HTTP_SECONDS, "query", gate_rows, filters={"contains": "gate"})


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
