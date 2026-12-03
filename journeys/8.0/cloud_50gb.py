"""Run the 8.0 O1 cloud acceptance on the Linux VM holding the release candidate."""

import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import islice

from contract import (BATCH, WRITERS, Client, checkpoint, cleanup, document, finish, peak, post,
                      remaining, route, search, watch_memory)
from fixture import DAY_MS, PROBE, address, digest, mixed_row, timestamp
from lib import Bog, expect, run
from tail import Tail

BASE_BYTES = 50_000_000_000
COPY_INDEX = 30 * DAY_MS
END = "2026-02-02T00:00:00Z"
FILLER_PREFIX = "level=info svc=loader trace="
COMMAND = "stat /srv/archiveprobe"


def base_rows(total):
    i = 0
    used = 0
    while True:
        row = mixed_row(i, cloud=True)
        size = len(row["line"]) + 1
        if total - used - size < 256:
            break
        yield row
        used += size
        i += 1
    payload_size = total - used - len(FILLER_PREFIX) - 1
    payload = "".join(digest(j).hex() for j in range((payload_size + 63) // 64))
    yield {"ts": timestamp(i), "line": FILLER_PREFIX + payload[:payload_size]}


def fill_base(pool, clients, deadline):
    source = base_rows(BASE_BYTES)
    pending = deque()
    count, size = 0, 0
    while rows := list(islice(source, BATCH)):
        # Each writer has at most one outstanding request and one 500-row body.
        if len(pending) == WRITERS:
            finish(pending.popleft(), deadline, "base ingest to return 204")
        client = clients[count // BATCH % WRITERS]
        pending.append(pool.submit(post, client, rows, deadline))
        count += len(rows)
        size += sum(len(row["line"]) + 1 for row in rows)
    for request in pending:
        finish(request, deadline, "base ingest to return 204")
    if size != BASE_BYTES:
        raise RuntimeError(f"wrong cloud base fixture size: {size}")
    return count


def probes(reader, originals, copies, deadline):
    search(reader, route(end=END, contains=PROBE, limit=5), originals + copies, deadline)
    for i, class_uid, field, value, old, new in (
        (3, 3002, "user.name", PROBE, originals[0], copies[0]),
        (4, 1007, "process.cmd_line", COMMAND, originals[1], copies[1]),
    ):
        event = {"class_uid": class_uid, "status_id": 1, field: value,
                 "src_endpoint.ip": address(*digest(i)[:3])}
        path = route("/events", end=END, limit=3, class_uid=class_uid, status_id=1, **{field: value})
        search(reader, path, [old, new], deadline, events=[event, event])


def live_waves(bog, pool, clients, admin, base, deadline):
    originals = [mixed_row(i, cloud=True) for i in (3, 4)]
    copies = [dict(row, ts=timestamp(COPY_INDEX + i)) for i, row in enumerate(originals)]
    with Tail(bog, copies, deadline) as tail:
        tail.wait_ready(deadline)
        previous_start = 0
        advanced = False
        for wave in range(256):
            first = base + wave * WRITERS * BATCH
            payloads = [[mixed_row(i, cloud=True) for i in range(start, start + BATCH)]
                        for start in range(first, first + WRITERS * BATCH, BATCH)]
            time.sleep(max(0, previous_start + 0.1 - time.monotonic()))
            remaining(deadline, "256 live ingest waves to finish within 90 minutes")
            previous_start = time.monotonic()
            requests = [pool.submit(post, client, rows, deadline) for client, rows in zip(clients, payloads)]
            if wave == 0:
                ack = post(admin, copies, deadline)
                probes(admin, originals, copies, deadline)
                archived = document(admin, "/checkpointz", deadline).get("archived_rows")
                expect(archived == base, f"archived_rows={base} after the first searches",
                       f"archived_rows={archived!r}")
                for row in copies:
                    tail.check_row(row, ack)
            else:
                probes(admin, originals, copies, deadline)
                archived = document(admin, "/checkpointz", deadline).get("archived_rows")
                expect(type(archived) is int and archived >= base, "the sealed prefix to retain at least the base rows",
                       f"archived_rows={archived!r}")
                advanced |= archived > base
            for request in requests:
                finish(request, deadline, f"all eight POSTs in wave {wave + 1} to return 204")
        expect(advanced, "archived_rows to advance beyond the base during the live waves",
               f"archived_rows stayed at {base}")
        peak(bog)


def journey(args, bog: Bog):
    with cleanup(bog), watch_memory(bog), ExitStack() as sockets:
        bog.start(timeout=remaining(args.deadline, "Bog to start"), probe_path="/ready")
        clients = [sockets.enter_context(Client(bog)) for _ in range(WRITERS)]
        admin = sockets.enter_context(Client(bog))
        pool = ThreadPoolExecutor(max_workers=WRITERS)
        try:
            base = fill_base(pool, clients, args.deadline)
            checkpoint(admin, args.deadline, "archived_rows", base)
            live_waves(bog, pool, clients, admin, base, args.deadline)
        finally:
            for client in clients:
                client.abort()
            pool.shutdown(wait=False, cancel_futures=True)


if __name__ == "__main__":
    run(journey, timeout=90 * 60, cleanup=False)
