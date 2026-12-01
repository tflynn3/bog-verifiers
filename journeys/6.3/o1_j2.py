"""Crash on a concurrent ingest acknowledgment and verify exact recovery."""

import http.client
import signal
import threading
import time
from contextlib import closing
from functools import partial
from urllib.parse import urlencode

from shared import (END, FAMILIES, START, check_response, check_rows, checked_post,
                    checkpoint, connection, encode_rows, fanout, matches_ts, post, prefix,
                    reap_on_failure, records, remaining, require_disk, row, start, stop, walk)
from lib import Bog, expect, run

WITNESS = "Jan 2 00:00:00 host sshd[123]: Accepted password for witness63 from 192.0.2.10 port 22000 ssh2"
HTTP_LIMIT = 4
BATCHES = 16
BATCH_ROWS = 32
SEED = [row(0, WITNESS), row(0, WITNESS)]


def batches(corpus):
    queues = []
    for sender, family in enumerate(FAMILIES):
        lines = list(prefix(corpus, family, BATCHES * BATCH_ROWS))
        sender_batches = []
        for batch in range(BATCHES):
            ms = 1 + 4 * batch + sender
            offset = batch * BATCH_ROWS
            rows = [row(ms, line) for line in lines[offset:offset + BATCH_ROWS]]
            if sender == 0 and batch < BATCHES - 1:
                rows.append(row(ms, WITNESS))
            sender_batches.append(rows)
        queues.append(sender_batches)
    return queues


def crash_after_ack(bog, payloads, deadline):
    lock = threading.Lock()
    killed = False

    def send(payload, end):
        nonlocal killed
        with closing(connection(bog)) as conn:
            try:
                status, _, _ = post(conn, payload, min(end - 2, time.monotonic() + HTTP_LIMIT),
                                    watchdog=True)
            except (OSError, http.client.HTTPException):
                return False
            if status != 204:
                return False
            with lock:
                first = not killed
                killed = True
            if first:
                code = bog.kill(timeout=2)
                expect(code == -signal.SIGKILL, "Bog to be killed and reaped after the first final 204",
                       f"exit {bog.proc.returncode}")
            return True

    workers = [partial(send, sender[-1]) for sender in payloads]
    _, acknowledged = fanout(workers, deadline, "the final four POSTs and crash to finish", seconds=6)
    expect(any(acknowledged), "at least one final POST /ingest to return 204 within 4s",
           "no final 204")
    return acknowledged


def check_recovery(bog, queues, acknowledged, deadline):
    rounds = list(zip(*queues))
    required = SEED + [item for batch in rounds[:-1] for sender in batch for item in sender]
    max_rows = len(required) + sum(map(len, rounds[-1]))
    actual = walk(bog, deadline, HTTP_LIMIT, max_rows)
    offset = len(required)
    check_rows(actual[:offset], required, "recovered seed and first 15 acknowledged batches per sender")
    for sender, received in enumerate(acknowledged):
        final = queues[sender][-1]
        present = offset < len(actual) and matches_ts(actual[offset]["ts"], final[0]["ts"])
        if received or present:
            after_batch = offset + len(final)
            check_rows(actual[offset:after_batch], final, f"recovered final batch from sender {sender}")
            offset = after_batch
    expect(len(actual) == offset, f"recovery to return exactly the {offset} accepted rows",
           f"{len(actual)} rows")

    query = urlencode({"start": START, "end": END, "class_uid": 3002, "user.name": "witness63"})
    action = "GET /events for witness63"
    status, _, body = bog.request("GET", "/events?" + query,
                                  timeout=min(HTTP_LIMIT, remaining(deadline, action)))
    check_response(status, body, 200, action)
    events = list(records(body, action))
    witnesses = SEED + [batch[-1] for batch in queues[0][:-1]]
    check_rows(events, witnesses, action)
    for index, result in enumerate(events, 1):
        event = result.get("event")
        status_id = event.get("status_id") if isinstance(event, dict) else None
        expect(type(status_id) is int and status_id == 1,
               f"{action} row {index} to have event.status_id=1", repr(status_id)[:100])


def journey(args, bog: Bog):
    deadline = args.deadline - 2
    require_disk(args.workdir)
    queues = batches(args.corpus)
    payloads = [[encode_rows(batch) for batch in sender] for sender in queues]

    def send(index, end):
        with closing(connection(bog)) as conn:
            for batch, payload in enumerate(payloads[index][:-1]):
                checked_post(conn, payload, min(end, time.monotonic() + HTTP_LIMIT),
                             f"sender {index} batch {batch}", 204, watchdog=True)

    with reap_on_failure(bog):
        start(bog, deadline, 8, HTTP_LIMIT)
        action = "seed POST /ingest"
        status, _, body = bog.ingest_response(SEED, timeout=min(HTTP_LIMIT, remaining(deadline, action)))
        check_response(status, body, 204, action)
        checkpoint(bog, deadline, 2, HTTP_LIMIT)
        action = "POST /ingest with an invalid timestamp"
        status, _, body = bog.ingest_response(
            SEED + [{"ts": "bad", "line": WITNESS}], timeout=min(HTTP_LIMIT, remaining(deadline, action)))
        check_response(status, body, 400, action)

        workers = [partial(send, sender) for sender in range(len(FAMILIES))]
        fanout(workers, deadline, "all four senders to acknowledge their first 15 batches")
        acknowledged = crash_after_ack(bog, payloads, deadline)

        start(bog, deadline, 8, HTTP_LIMIT)
        check_recovery(bog, queues, acknowledged, deadline)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
