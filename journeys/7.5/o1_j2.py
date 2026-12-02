"""Check paced live visibility, event latency, and durable crash recovery."""

import http.client
import json
import select
import signal
import subprocess
import threading
import time
from contextlib import ExitStack, closing

from contract import (BATCH, NDJSON, Client, Threads, empty_ack, ingest, linux, managed, remaining, route,
                      wait_checkpoint, write_phase, writers)
from fixture import Fixture, digest, recovery_line
from lib import Bog, expect, run
from visibility import Queries, Tail

LIVE = 320_000
CRASH = 328_000
END = 336_000


def events(client, group, start, deadline, fixture):
    fast = 0
    for n in range(100):
        if group.pause(start + 1.9 + n * 0.02):
            return
        i = 2 * n
        user = "u" + digest(i)[:16]
        path = route(i, i + 1, "/events", **{"class_uid": 3002, "user.name": user})
        sent = time.monotonic()
        body, _, received = client.exchange(deadline, "GET", path)
        fast += received - sent < 0.010
        rows = body.splitlines()
        expect(len(rows) == 1, f"GET /events to return one event for row {i}", f"{len(rows)} events")
        fixture.match(rows[0], i, i + 1, "/events")
        try:
            event = json.loads(rows[0])["event"]
            found = event["class_uid"], event["user"]["name"]
        except (ValueError, KeyError, TypeError):
            found = None
        expect(found == (3002, user), f"row {i} to map to class 3002 and user {user}", repr(found))
    expect(fast >= 95, "at least 95 of 100 event requests to finish in under 10ms", f"{fast}/100")


def crash(bog, clients, fixture, deadline):
    group = Threads()
    barrier = threading.Barrier(len(clients))
    changed = threading.Event()
    lock = threading.Lock()
    sent, acknowledged = set(), set()
    killed = []
    action = "SIGKILL Bog after a full final POST body is sent with its response pending"

    def post(client, first):
        try:
            client.prepare(deadline, action)
            body = fixture.batch(first)
            client.putrequest("POST", "/ingest")
            client.putheader("Content-Type", NDJSON["Content-Type"])
            client.putheader("Content-Length", str(len(body)))
            client.endheaders()
            barrier.wait(remaining(deadline, action))
            client.send(body)
            with lock:
                sent.add(first)
                if not killed and not select.select([client.sock], [], [], 0)[0]:
                    expect(bog.proc.poll() is None, action, f"Bog exited {bog.proc.returncode} before SIGKILL")
                    bog.proc.send_signal(signal.SIGKILL)
                    killed.append(time.monotonic())
                    changed.set()
            with client.getresponse() as response:
                empty_ack(response.status, response.headers, response.read())
                acknowledged.add(first)
        except TimeoutError as exc:
            expect(False, action, repr(exc))
        except (OSError, http.client.RemoteDisconnected, http.client.IncompleteRead) as exc:
            expect(bool(killed), action, f"writer {first} disconnected before SIGKILL: {exc!r}")
        except (threading.BrokenBarrierError, http.client.HTTPException) as exc:
            expect(False, action, repr(exc))

    posts = [group.start(post, client, CRASH + w * BATCH) for w, client in enumerate(clients)]
    while not changed.wait(min(0.02, remaining(deadline, action))):
        group.check()
        expect(any(thread.is_alive() for thread in posts), action,
               "all final POSTs completed without a pending response")
    reap_by = min(deadline, killed[0] + 2)
    try:
        code = bog.proc.wait(timeout=remaining(reap_by, "Bog to be reaped within 2s of SIGKILL"))
    except subprocess.TimeoutExpired:
        code = None
    expect(code == -signal.SIGKILL, "Bog to be reaped within 2s of SIGKILL", f"exit {code}")
    group.join(reap_by, "all final POST acknowledgments to be recorded through disconnect")
    return sent, acknowledged


def recover(client, fixture, sent, acknowledged, deadline):
    counts = [0] * (END // BATCH)
    previous = -1
    cursors = set()
    path = route(0, END, limit=BATCH, page=1)
    while True:
        body, headers, _ = client.exchange(deadline, "GET", path)
        rows = body.splitlines()
        expect(len(rows) <= BATCH, "each recovery query page to contain at most 1000 rows",
               f"{len(rows)} rows")
        for row in rows:
            i = fixture.match(row, 0, END, "recovery /query")
            expect(i > previous, "recovered rows once in increasing timestamp order",
                   f"row {i} after row {previous}")
            counts[i // BATCH] += 1
            previous = i
        cursor = headers.get("Bog-Next-Cursor")
        if cursor is None:
            break
        expect(cursor and cursor not in cursors, "recovery cursors to advance to exhaustion",
               "empty or repeated Bog-Next-Cursor")
        cursors.add(cursor)
        path = route(0, END, limit=BATCH, cursor=cursor)
    for batch, count in enumerate(counts):
        first = batch * BATCH
        required = first < CRASH or first in acknowledged
        allowed = (BATCH,) if required else (0, BATCH) if first in sent else (0,)
        expect(count in allowed, f"recovery of batch {first} to contain {' or '.join(map(str, allowed))} exact rows",
               f"{count} rows")


def journey(args, bog: Bog):
    linux()
    with ExitStack() as evidence:
        fixture = Fixture(args.workdir, END, recovery_line, evidence)
        deadline = args.deadline - 6
        with managed(bog), ExitStack() as clients:
            ready_by = min(deadline, time.monotonic() + 5)
            bog.start(timeout=remaining(ready_by, "Bog to start"))
            tail = Tail(bog, args.workdir, evidence, clients, ready_by)
            producers = writers(bog, clients)
            admin = clients.enter_context(closing(Client(bog.port)))
            event_client = clients.enter_context(closing(Client(bog.port)))
            group = Threads()
            clients.callback(group.cancel.set)
            send = ingest(fixture)
            start = time.monotonic() + 0.025
            live_by = min(deadline, start + 12)
            queries = Queries(bog, args.workdir, evidence, clients, group, live_by)
            event_worker = group.start(events, event_client, group, start, live_by, fixture)
            acks, traffic = write_phase(group, producers, send, 0, LIVE, start, live_by, interval=0.1,
                                        on_ack=queries.after_ack)
            group.join(live_by, "40 waves of eight writers to finish within 12s", traffic)
            group.join(live_by, "all 100 event requests to finish within 12s", [event_worker])
            queries.finish(group, live_by)
            group.pause(max(acks.values()) + 1)
            tail.close()
            remaining(live_by, "live traffic and observation to finish within 12s")

            before_crash = min(deadline, time.monotonic() + 16)
            wait_checkpoint(admin, before_crash, LIVE)
            _, traffic = write_phase(group, producers, send, LIVE, CRASH, time.monotonic(), before_crash)
            group.join(before_crash, "eight post-checkpoint POSTs to return empty 204s within 16s", traffic)
            sent, acknowledged = crash(bog, producers, fixture, deadline)
            clients.close()

            bog.start(timeout=min(10, remaining(deadline, "Bog to restart")), create_data_dir=False)
            with closing(Client(bog.port)) as reader:
                recover(reader, fixture, sent, acknowledged, min(deadline, time.monotonic() + 40))
        query_seen = queries.check(fixture, acks, 0, LIVE, deadline)
        tail.check(fixture, acks, 0, LIVE, query_seen, deadline)


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
