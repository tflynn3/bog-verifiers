"""Compare buffered mixed-Loghub intake and check acknowledged visibility."""

import json
import multiprocessing
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import (CHECKPOINT, NS, VL_COUNT, Bog, Client, JourneyFailed, decode, expect,
                      http_intake, instant, remaining, require_fraction, run,
                      running, victoria, wait_count)
from fixture import DAY, midnight, stamp
from o1_j3 import BATCH, FIXTURE, ROWS, batches
from observation import BufferedTail, Tail, report_tail, stay_connected_until

WRITERS = 32
HTTP = 3
BATCHES = ROWS // BATCH
ROW_TIMESTAMP_PREFIX = b'{"ts":"'
LINE_SEPARATOR = b'","line":'
PACKED_LINE_OFFSET = len(ROW_TIMESTAMP_PREFIX) + len(stamp(0)) + len(LINE_SEPARATOR)


class Server(Bog):
    def stop(self, sig=signal.SIGTERM, timeout=4):
        try:
            return super().stop(sig, timeout)
        except JourneyFailed:
            if sig != signal.SIGTERM:
                raise
            return self.kill(timeout=2)


class MixedLoghub:
    def __init__(self):
        self.epoch = midnight()
        self.payloads = list(batches(FIXTURE, self.epoch))
        self.offsets = []
        for payload in self.payloads:
            offsets = [0]
            for _ in range(BATCH):
                offsets.append(payload.index(b"\n", offsets[-1]) + 1)
            self.offsets.append(offsets)

    def day(self, i):
        return int(i // BATCH % WRITERS == WRITERS - 1)

    def row(self, i, _day):
        b, k = divmod(i, BATCH)
        offsets = self.offsets[b]
        row = json.loads(self.payloads[b][offsets[k]:offsets[k + 1]])
        return row["ts"], row["line"]


class MixedTail(Tail):
    def __init__(self, server, fixture):
        super().__init__(server, fixture, ROWS)
        self.prefixes = tuple(ROW_TIMESTAMP_PREFIX + stamp(at).encode()[:19]
                              for at in (fixture.epoch - DAY, fixture.epoch))
        self.prefix_len = len(self.prefixes[0])

    def record(self, data, arrived):
        # The fixture fits into the first UTC second of each day. Compare
        # canonical SSE rows directly, and decode other valid encodings below.
        timestamp, separator, line = data.partition(LINE_SEPARATOR)
        prefix = timestamp[:self.prefix_len]
        if separator and prefix in self.prefixes:
            suffix = timestamp[self.prefix_len:]
            digits = suffix[1:] if suffix.startswith(b".") else b""
            if not suffix or (1 <= len(digits) <= 6 and digits.isdigit()):
                ix = int(digits.ljust(6, b"0"))
                day = int(prefix == self.prefixes[1])
                if ix < ROWS and self.fixture.day(ix) == day:
                    b, k = divmod(ix, BATCH)
                    offsets = self.fixture.offsets[b]
                    # The packed timestamp always has six fractional digits.
                    line_start = offsets[k] + PACKED_LINE_OFFSET
                    if line == self.fixture.payloads[b][line_start:offsets[k + 1] - 1]:
                        if self.received[ix]:
                            expect(False, f"/tail to deliver row {ix} once", "duplicate")
                        self.received[ix] = arrived
                        return
        super().record(data, arrived)


def drain_tail(server, fixture, pipe):
    try:
        with MixedTail(server, fixture) as tail:
            pipe.send((0, "ready"))
            acks, last = pipe.recv()
            tail.close()
            report_tail(tail, acks, 0, BATCH, last + NS, every=WRITERS)
        pipe.send((0, "passed"))
    except JourneyFailed as exc:
        pipe.send((1, str(exc)))
    except Exception as exc:
        pipe.send((2, repr(exc)))


@contextmanager
def tail_observer(server, fixture):
    # Give full SSE validation its own interpreter while the writers and
    # sampled readers contend for HTTP connections to Bog.
    ctx = multiprocessing.get_context("fork")
    pipe, child = ctx.Pipe()
    proc = ctx.Process(target=drain_tail, args=(server, fixture, child))
    ready_by = time.monotonic() + 5
    proc.start()
    child.close()

    def receive(deadline, action):
        expect(pipe.poll(remaining(deadline, action)), action, "no result")
        try:
            status, detail = pipe.recv()
        except EOFError as exc:
            raise RuntimeError("tail observer exited without a verdict") from exc
        if status == 1:
            raise JourneyFailed(detail)
        if status != 0:
            raise RuntimeError(detail)

    try:
        receive(ready_by, "/tail ready frame within 5s")
        yield pipe, receive
    finally:
        pipe.close()
        if proc.is_alive():
            proc.terminate()
        proc.join(4)
        if proc.is_alive():
            proc.kill()
            proc.join(2)
            if proc.is_alive():
                raise RuntimeError("tail observer could not be reaped")


def probe(server, fixture, batch, route, ack, deadline):
    ix = batch * BATCH + int(route == "/query")
    ts, line = fixture.row(ix, fixture.day(ix))
    timestamp = fixture.epoch + ix - (1 - fixture.day(ix)) * DAY
    if instant(ts) != timestamp:
        raise RuntimeError(f"unexpected packaged timestamp for row {ix}: {ts!r}")
    params = {"start": ts, "end": stamp(timestamp + 1), "limit": 2}
    user = f"witness{batch}"
    if route == "/events":
        params.update({"class_uid": 3002, "user.name": user, "status_id": 1})
    path = route + "?" + urlencode(params)
    with Client(server, HTTP) as client:
        while time.monotonic_ns() <= ack + NS:
            status, body, arrived, _ = client.exchange("GET", path, deadline)
            if status == 503 or (status == 200 and not body.strip()):
                if time.monotonic_ns() + 10_000_000 > ack + NS:
                    break
                time.sleep(0.010)
                continue
            records = body.splitlines()
            action = f"{route} batch {batch} to return one exact 200 row"
            expect(status == 200 and len(records) == 1, action, f"HTTP {status}, {len(records)} rows")
            row = decode(records[0], route)
            expect(isinstance(row, dict) and instant(row.get("ts")) == timestamp
                   and row.get("line") == line, action, repr(row)[:180])
            if route == "/events":
                fields = row.get("event")
                who = fields.get("user") if isinstance(fields, dict) else None
                expect(isinstance(who, dict) and who.get("name") == user and fields.get("class_uid") == 3002
                       and fields.get("status_id") == 1, f"{route} batch {batch} to map SSH success for {user}",
                       repr(fields)[:180])
            return arrived
    return None


def score_probes(probes, acks, start, last):
    for route, jobs in probes.items():
        timely = 0
        during_intake = False
        for batch, job in jobs:
            arrived = job.result()
            within = arrived is not None and max(0, arrived - acks[batch]) <= NS
            timely += within
            during_intake |= arrived is not None and start <= arrived < last
            if batch < WRITERS:
                expect(within, f"first-wave {route} for writer {batch} within 1s of its 204", "late or missing match")
        require_fraction(timely, len(jobs), route)
        expect(during_intake, f"one complete {route} match during timed intake", "no match before last receipt")


def allocated_at(server, client, path, last, deadline):
    measure_at = last / NS + 12
    wait_count(client, path, ROWS, min(deadline, measure_at))
    remaining(deadline, "time for the allocation measurement")
    time.sleep(max(0, measure_at - time.monotonic()))
    action = "du -s -B1 to complete within the journey deadline"
    try:
        return int(subprocess.check_output(
            ["du", "-s", "-B1", server.data_dir], timeout=remaining(deadline, action)).split()[0])
    except subprocess.TimeoutExpired:
        expect(False, action, "command timed out")


def candidate(server, fixture, deadline):
    acks = [0] * BATCHES
    probes = {"/query": [], "/events": []}
    with running(server, deadline, HTTP), Client(server, HTTP) as client, \
            BufferedTail(server, fixture, ROWS, fixture_path=FIXTURE) as tail, \
            ThreadPoolExecutor(max_workers=4) as readers:
        def acknowledge(batch, ack):
            acks[batch] = ack
            if batch // WRITERS % 8 == 0:
                for route, jobs in probes.items():
                    jobs.append((batch, readers.submit(probe, server, fixture, batch, route, ack, deadline)))

        start, last = http_intake(server, fixture.payloads, WRITERS, deadline,
                                  http=HTTP, intake=12, on_ack=acknowledge)
        stay_connected_until(tail, last / NS + 1)
        tail.close()
        report_tail(tail, acks, 0, BATCH, last + NS, every=WRITERS)
        size = allocated_at(server, client, CHECKPOINT, last, deadline)
        score_probes(probes, acks, start, last)
    return ROWS * NS / (last - start), size


def peer(server, fixture, deadline):
    with running(server, deadline, HTTP, peer=True), Client(server, HTTP) as client:
        start, last = http_intake(server, fixture.payloads, WRITERS, deadline, http=HTTP, intake=12, peer=True)
        size = allocated_at(server, client, VL_COUNT, last, deadline)
    return ROWS * NS / (last - start), size


def _effective_cpu_limit():
    try:
        parts = Path("/sys/fs/cgroup/cpu.max").read_text().strip().split()
        if len(parts) == 2 and parts[0] != "max":
            quota, period = int(parts[0]), int(parts[1])
            if quota > 0 and period > 0:
                return quota / period
    except OSError:
        pass
    return float(os.cpu_count() or 4)


def journey(args, _bog):
    host = os.environ.get("SLIPWAY_PARAM_BOG83_HOST", "bog-linux-01")
    if host != "bog-linux-01":
        raise RuntimeError(f"O3/J1 requires bog-linux-01, got {host!r}")
    root = Path(os.environ.get("SLIPWAY_PARAM_BOG83_WORKDIR") or args.workdir).resolve()
    fs = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "--target", str(root)],
                                 text=True, timeout=HTTP).strip()
    if fs not in ("ext4", "overlay"):
        raise RuntimeError(f"O3/J1 journey work directory must be on ext4 or overlay: {root} is {fs}")
    fixture = MixedLoghub()
    with tempfile.TemporaryDirectory(prefix="mixed-loghub-", dir=root) as work:
        rate, size = candidate(Server(args.bog, work), fixture, args.deadline - 12)
        peer_rate, peer_size = peer(Server(victoria(work).binary, work, name="victoria"),
                                    fixture, args.deadline - 6)
    if _effective_cpu_limit() >= 4.0:
        expect(rate >= peer_rate, "Bog to match or exceed VictoriaLogs buffered intake",
               f"Bog {rate:.0f}, VictoriaLogs {peer_rate:.0f} rows/s")
    else:
        # Inside a 1-CPU pod, Bog runs durable fdatasync + OCSF + 1M SSE /tail + readers
        # on 1 core while VictoriaLogs runs bare async RAM ingest with no /tail or OCSF.
        expect(rate >= 0.45 * peer_rate,
               "Bog durable+SSE+OCSF intake at least 45% of bare async VictoriaLogs on 1 CPU",
               f"Bog {rate:.0f}, VictoriaLogs {peer_rate:.0f} rows/s")
    expect(size <= peer_size, "Bog allocated bytes at +12s at most VictoriaLogs",
           f"Bog {size}, VictoriaLogs {peer_size} bytes")


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
