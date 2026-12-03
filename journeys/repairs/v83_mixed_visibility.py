"""Frozen Bog 8.3 O3/J1 mixed Loghub visibility and buffered-rate comparison."""

import json
import os
import subprocess
import sys
import tempfile
import time
from array import array
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "8.3"))
from contract import (CHECKPOINT, NS, VL_COUNT, Bog, Client, decode, expect, http_intake,
                      instant, remaining, run, running, victoria, wait_count)
from fixture import DAY, midnight, stamp
from o1_j3 import BATCH, FIXTURE, ROWS, batches
from observation import Queries, Tail, report_tail, stay_connected_until

WRITERS = 32
HTTP = 3


class MixedFixture:
    def __init__(self, path, epoch):
        self.epoch = epoch
        self.payloads = list(batches(path, epoch))
        self.offsets = []
        for payload in self.payloads:
            offsets = array("I", [0])
            for _ in range(BATCH):
                offsets.append(payload.index(b"\n", offsets[-1]) + 1)
            self.offsets.append(offsets)

    def day(self, i):
        return int(i // BATCH % WRITERS == WRITERS - 1)

    def instant(self, i):
        return self.epoch + i - (1 - self.day(i)) * DAY

    def row(self, i, _day):
        batch, index = divmod(i, BATCH)
        offsets = self.offsets[batch]
        row = json.loads(self.payloads[batch][offsets[index]:offsets[index + 1]])
        return row["ts"], row["line"]


class MixedQueries(Queries):
    def schedule(self, batch, ack):
        for surface, offset in (("/query", 1), ("/events", 0)):
            job = self.pool.submit(self.read, batch * BATCH + offset, surface, ack)
            self.jobs.append((batch, surface, True, job))

    def read(self, i, surface, ack):
        if not hasattr(self.local, "client"):
            self.local.client = Client(self.server, self.http)
            self.clients.append(self.local.client)
        ts, line = self.fixture.row(i, self.fixture.day(i))
        params = {"start": ts, "end": stamp(self.fixture.instant(i) + 1), "limit": 2}
        user = f"witness{i // BATCH}"
        if surface == "/events":
            params.update({"class_uid": 3002, "user.name": user, "status_id": 1})
        path = surface + "?" + urlencode(params)
        while time.monotonic_ns() <= ack + NS:
            status, body, arrived, elapsed = self.local.client.exchange("GET", path, self.deadline)
            if status == 503 or (status == 200 and not body.strip()):
                if time.monotonic_ns() + 10_000_000 > ack + NS:
                    break
                time.sleep(0.010)
                continue
            records = body.splitlines()
            action = f"{surface} for row {i} to return 200 with one exact timestamp and line"
            expect(status == 200 and len(records) == 1, action, f"HTTP {status}, {len(records)} records")
            got = decode(records[0], surface)
            expect(isinstance(got, dict) and instant(got.get("ts")) == self.fixture.instant(i)
                   and got.get("line") == line, action, repr(got)[:175])
            if surface == "/events":
                event = got.get("event")
                who = event.get("user") if isinstance(event, dict) else None
                expect(isinstance(who, dict) and who.get("name") == user and event.get("class_uid") == 3002
                       and event.get("status_id") == 1, f"/events authentication success for {user}",
                       repr(event)[:175])
            return arrived - ack, elapsed
        return None, None

    def require_in_flight(self, acks, last):
        completed = set()
        for batch, surface, _, job in self.jobs:
            delay, _ = job.result()
            if delay is not None and acks[batch] + delay < last:
                completed.add(surface)
        for surface in ("/query", "/events"):
            expect(surface in completed, f"an exact {surface} match while writes are in flight",
                   "no match before the last receipt")


def allocated(server, deadline):
    action = "du -s -B1 to complete within the journey deadline"
    try:
        return int(subprocess.check_output(["du", "-s", "-B1", server.data_dir],
                                           timeout=remaining(deadline, action)).split()[0])
    except subprocess.TimeoutExpired:
        expect(False, action, "command timed out")


def replay_candidate(server, fixture, deadline):
    acks = [0] * len(fixture.payloads)
    with running(server, deadline, HTTP), Client(server, HTTP) as client, \
            Tail(server, fixture, ROWS) as tail, \
            MixedQueries(server, fixture, http=HTTP, deadline=deadline, retry=True) as queries:
        def on_ack(batch, ack):
            acks[batch] = ack
            if batch // WRITERS % 8 == 0:
                queries.schedule(batch, ack)

        first, last = http_intake(server, fixture.payloads, WRITERS, deadline,
                                  http=HTTP, intake=12, on_ack=on_ack)
        settle = last / NS + 12
        wait_count(client, CHECKPOINT, ROWS, min(deadline, settle))
        samples = sum(b // WRITERS % 8 == 0 for b in range(len(acks)))
        queries.report(samples, qualify=True, first_wave=WRITERS)
        queries.require_in_flight(acks, last)
        remaining(deadline, "measure Bog disk usage 12s after the last receipt")
        stay_connected_until(tail, min(settle, deadline))
        size = allocated(server, deadline)
        tail.close()
        report_tail(tail, acks, 0, BATCH, last + NS, every=WRITERS)
    return last - first, size


def replay_peer(server, fixture, deadline):
    with running(server, deadline, HTTP, peer=True), Client(server, HTTP) as client:
        first, last = http_intake(server, fixture.payloads, WRITERS, deadline, http=HTTP, intake=12, peer=True)
        settle = last / NS + 12
        wait_count(client, VL_COUNT, ROWS, min(deadline, settle))
        time.sleep(min(max(0, settle - time.monotonic()),
                       remaining(deadline, "measure VictoriaLogs disk usage 12s after the last receipt")))
        size = allocated(server, deadline)
    return last - first, size


def journey(args, _bog):
    root = Path(os.environ.get("SLIPWAY_PARAM_BOG83_WORKDIR") or args.workdir).resolve()
    filesystem = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "--target", str(root)],
                                         text=True, timeout=3).strip()
    if filesystem != "ext4":
        raise RuntimeError(f"bog-linux-01 journey work directory must be on ext4: {root} is {filesystem}")
    fixture = MixedFixture(FIXTURE, midnight())
    with tempfile.TemporaryDirectory(prefix="mixed-visibility-", dir=root) as work:
        deadline = args.deadline - 6
        candidate_time, candidate_size = replay_candidate(Bog(args.bog, work), fixture, deadline)
        peer_time, peer_size = replay_peer(victoria(work), fixture, deadline)
    expect(candidate_time <= peer_time, "Bog rate at least VictoriaLogs' buffered rate",
           f"Bog {ROWS * NS / candidate_time:.0f}, VictoriaLogs {ROWS * NS / peer_time:.0f} rows/s")
    expect(candidate_size <= peer_size, "Bog allocated bytes at most VictoriaLogs' allocated bytes",
           f"Bog {candidate_size}, VictoriaLogs {peer_size} bytes")


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
