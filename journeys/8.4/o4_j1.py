"""Measure matched live intake with ACK-triggered searches and full Bog SSE."""

import http.client
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from pathlib import Path
from urllib.parse import urlencode

from archive import Bog, events_path, expect, installation, records, run
from bench import Client, FIXTURES, NS, ROWS, count, cpus, instant, intake, microstamp, mixed, running, shell, victoria
from observation import BufferedTail, stay_connected_until
from parquet import check_result
from search import Probe, logsql


@contextmanager
def vl_tail(server):
    conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=3)
    conn.connect()
    socket = conn.sock
    socket.settimeout(None)
    conn.request("GET", "/select/logsql/tail?query=*")
    failures = []
    done = threading.Event()

    def drain():
        try:
            with conn.getresponse() as response:
                if response.status != 200:
                    failures.append(f"HTTP {response.status}")
                while not done.is_set() and response.read(8192):
                    pass
        except (OSError, http.client.HTTPException) as exc:
            if not done.is_set():
                failures.append(repr(exc))

    thread = threading.Thread(target=drain, daemon=True)
    thread.start()
    try:
        yield
        expect(not failures, "VictoriaLogs tail to remain available", repr(failures))
    finally:
        done.set()
        with suppress(OSError):
            socket.shutdown(2)
        thread.join(timeout=2)
        conn.close()


def test_probe(server, peer, batch, route, row, ack, deadline):
    start = row["ts"]
    end = microstamp(instant(start) + 1)
    fields = {"class_uid": 3002, "user.name": f"witness{batch}", "status_id": 1} if route else {}
    if peer:
        url = logsql(Probe(start, end, [row], row["line"]))
    elif fields:
        url = events_path(start, end, {"limit": 2, **fields})
    else:
        url = "/query?" + urlencode({"start": start, "end": end, "limit": 2})
    with Client(server, 3) as client:
        while time.monotonic() < deadline:
            code, body, arrived, _ = client.exchange("GET", url, deadline)
            if code == 200 and body:
                found = records(body, url)
                if peer:
                    found = [{"ts": r["_time"], "line": r["_msg"]} for r in found]
                projection = {} if peer or not fields else {**fields, "src_endpoint.ip": "192.0.2.10"}
                check_result(found, Probe(start, end, [row]), projection)
                return arrived
            expect(code in (200, 503), f"{url} to return exact rows after receipt", f"HTTP {code}")
            time.sleep(min(.010, max(0, deadline - time.monotonic())))
    return None


def exercise(args, server, batches, peer):
    acks = [0] * 1000
    jobs = [[], []]
    epoch = instant("2026-12-04T00:00:00Z")
    fixture = type("TailFixture", (), {"epoch": epoch})()
    observation = vl_tail(server) if peer else BufferedTail(
        server, fixture, ROWS, fixture_path=FIXTURES / "loghub-84-dec04.ndjson")
    began = time.monotonic()
    with observation as tail, ThreadPoolExecutor(4) as readers:
        if not peer:
            expect(time.monotonic() - began <= 1, "Bog SSE ready within 1s", f"{time.monotonic()-began:.3f}s")
        def ack(b, when):
            acks[b] = when
            if b // 32 % 8 == 0:
                first, second, _ = batches[b].split(b"\n", 2)
                for route, wire in enumerate((second, first)):
                    limit = args.deadline - 5 if peer else min(args.deadline - 5, when / NS + 1)
                    jobs[route].append((b, readers.submit(test_probe, server, peer, b, route, json.loads(wire), when, limit)))

        start, last = intake(server, batches, 32, args.deadline - 5, kind="vl" if peer else "bog", maximum=8, on_ack=ack)
        if not peer:
            stay_connected_until(tail, last / NS + 1)
            tail.close()
            expect(len(tail.received) == ROWS, "full SSE arrival ledger", str(len(tail.received)))
            exact = sum(0 < arrived <= last + NS for arrived in tail.received)
            timely = sum(0 < arrived <= acks[i // 1000] + NS for i, arrived in enumerate(tail.received))
            expect(exact == ROWS and timely * 100 >= ROWS * 99,
                   "all exact SSE by final ACK+1s and at least 99% by own ACK+1s",
                   f"{exact} total, {timely} timely")
        count(server, "vl" if peer else "bog", ROWS, last / NS + 12)
        for route, group in enumerate(jobs):
            expect(len(group) == 128, "128 probes per route", f"{len(group)} on route {route}")
            times = [(b, job.result()) for b, job in group]
            if peer:
                expect(all(when is not None and when <= last + 12 * NS for _, when in times),
                       "all VictoriaLogs exact probes by final ACK+12s", "late or missing probe")
            else:
                timely = sum(when is not None and when <= acks[b] + NS for b, when in times)
                expect(timely * 100 >= 128 * 99 and any(when is not None and when < last for _, when in times),
                       "at least 99% timely probes and one exact match during intake per route",
                       f"route {route}, {timely}/128 timely")
    return ROWS * NS / (last - start)


def journey(args, _bog: Bog):
    cpus()
    root = Path(os.environ.get("SLIPWAY_PARAM_BOG84_WORKDIR", args.workdir))
    fs = shell(["findmnt", "-n", "-o", "FSTYPE", "--target", str(root)], 3).decode().strip()
    if fs != "ext4" or os.environ.get("SLIPWAY_PARAM_BOG84_HOST", "bog-linux-01") != "bog-linux-01":
        raise RuntimeError(f"requires bog-linux-01 ext4, got {fs}")
    import tempfile
    with tempfile.TemporaryDirectory(dir=root, prefix="load-") as work:
        batches = mixed("dec04")
        bog = Bog(args.bog, work, extra_args=("-ocsf=true",))
        with installation(bog, "load", launch=False, term=3):
            with running(bog):
                rc = exercise(args, bog, batches, False)
        peer = victoria(work)
        with running(peer, kind="vl"):
            rate = exercise(args, peer, batches, True)
    expect(rc >= max(rate, 2_200_000), "Bog to match VictoriaLogs and reach 2.2M rows/s on ext4",
           f"Bog {rc:.0f}, VictoriaLogs {rate:.0f} rows/s")


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
