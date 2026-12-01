"""Compare checkpoint allocation to Loghub archives and replay exact rows after SIGKILL."""

import json
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from packed import (NDJSON, check_peak, check_status, disk_bytes, encode_rows, private_workspace, records,
                    remaining, request, same_timestamp, shutdown, timestamp, wait_for, watch_peak)


ROW_COUNT = 200_000
BATCH = 1000
PROBE = "release-probe-6.1-café"
LATE = {"ts": timestamp(1), "line": f"  {PROBE}\t "}


def fixture(corpus):
    level19 = corpus / "loghub-6.1-level19.zst"
    level3 = corpus / "loghub-6.1-level3.zst"
    sizes = level19.stat().st_size, level3.stat().st_size
    data = subprocess.run(["zstd", "-dc", "--", str(level3)], check=True, capture_output=True, timeout=10).stdout
    lines = data.split(b"\n")
    if len(lines) != ROW_COUNT + 1 or lines.pop() != b"":
        raise ValueError(f"bundled Loghub stream must have {ROW_COUNT} LF-terminated lines")
    return lines, sizes


def seed(bog, lines, deadline):
    for first in range(0, ROW_COUNT, BATCH):
        body = encode_rows({"ts": timestamp(i), "line": lines[i].decode("utf-8")}
                           for i in range(first, first + BATCH))
        acknowledged, _ = request(bog, deadline, "POST", "/ingest", 204, body=body, headers=NDJSON)
    return acknowledged


def await_checkpoint(bog, acknowledged, archives):
    level19, level3 = archives
    deadline = acknowledged + 25
    expected = (f"within 25s of the final ingest HTTP 204, GET /checkpointz to return HTTP 200 with "
                f"rows={ROW_COUNT} and du at most {level19} bytes, below {level3} and 4000000 bytes")

    def sample():
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(1, remaining(deadline, expected)))
        except JourneyFailed as exc:
            return False, str(exc).partition("; observed ")[2]
        if status != 200:
            return False, f"GET /checkpointz returned HTTP {status}, body {body[:120]!r}"
        try:
            rows = json.loads(body)["rows"]
        except (ValueError, KeyError, TypeError, RecursionError):
            return False, f"GET /checkpointz returned HTTP 200, body {body[:120]!r}"
        if type(rows) is not int or rows != ROW_COUNT:
            return False, f"GET /checkpointz returned HTTP 200 with rows={repr(rows)[:100]}"
        size, observed = disk_bytes(bog.data_dir, deadline, expected)
        return size is not None and size <= level19 and size < min(level3, 4_000_000), observed

    wait_for(deadline, expected, sample)


def originals(lines):
    for i, raw in enumerate(lines):
        ts = timestamp(i)
        yield ts, raw
        if i == 1:
            yield ts, LATE["line"].encode("utf-8")


def walk(bog, lines, deadline):
    expected = iter(originals(lines))
    action = "the 200001 ordered /query rows to arrive within 25s"
    start, end = timestamp(0), timestamp(200_000)
    cursor = None
    total = 0
    while True:
        response = bog.query_response(start, end, limit=BATCH, page=1 if cursor is None else None,
                                      cursor=cursor, timeout=remaining(deadline, action))
        check_status(response, 200, "each /query page")
        count = 0
        for ts, raw in records(response[2], "/query page"):
            count += 1
            total += 1
            wanted = next(expected, None)
            expect(wanted is not None, "exactly 200001 /query rows", f"at least {total} rows")
            if raw != wanted[1] or not same_timestamp(ts, wanted[0]):
                expect(False, f"row {total} with timestamp {wanted[0]} and raw bytes {wanted[1][:130]!r}",
                       f"timestamp {ts[:80]!r}, raw bytes {raw[:130]!r}")
        expect(count <= BATCH, f"at most {BATCH} rows per /query page", f"{count} rows")
        remaining(deadline, action)
        cursor = next((value for name, value in response[1].items() if name.lower() == "bog-next-cursor"), None)
        if cursor is None:
            break
        expect(cursor, "a nonempty Bog-Next-Cursor when present", "an empty cursor")
    expect(total == ROW_COUNT + 1, "exactly 200001 /query rows", f"{total} rows")


def literal(bog, deadline):
    action = "the literal /query for the late row"
    response = bog.query_response(timestamp(1), timestamp(2), contains=PROBE,
                                  timeout=remaining(deadline, action))
    check_status(response, 200, action)
    hits = list(records(response[2], action))
    expect(len(hits) == 1 and same_timestamp(hits[0][0], LATE["ts"]) and hits[0][1] == LATE["line"].encode(),
           f"{action} to return only {LATE!r}", f"{len(hits)} rows, first row {repr(hits[:1])[:220]}")


def journey(args, bog: Bog):
    with private_workspace(args, bog):
        lines, archives = fixture(Path(args.corpus))
        bog.start(timeout=10)
        ingest_deadline = time.monotonic() + 25
        with watch_peak(bog):
            acknowledged = seed(bog, lines, ingest_deadline)
            await_checkpoint(bog, acknowledged, archives)
            acknowledged, _ = request(bog, time.monotonic() + 3, "POST", "/ingest", 204,
                                      body=encode_rows([LATE]), headers=NDJSON)
        check_peak(bog.proc)
        expected = "Bog to be killed and reaped within 5s of the late HTTP 204"
        code = bog.kill(timeout=remaining(acknowledged + 5, expected))
        expect(code == -signal.SIGKILL and time.monotonic() <= acknowledged + 5, expected,
               f"exit {bog.proc.returncode}")

        bog.restart(timeout=10)
        # Leave time for forced reaping and removal of the private directory.
        finish = args.deadline - 6
        walk_deadline = min(time.monotonic() + 25, finish)
        with watch_peak(bog):
            walk(bog, lines, walk_deadline)
            literal(bog, finish)
        shutdown(bog, finish)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
