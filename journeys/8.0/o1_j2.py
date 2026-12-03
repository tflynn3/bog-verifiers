"""Open v7.5 data in place and recover batch-atomic writes across SIGKILL."""

import http.client
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

from contract import (BATCH, NDJSON, WRITERS, Client, Work, checkpoint, cleanup, finish,
                      ingest_range, launch, peak, remaining, route, search, start, stop,
                      walk, watch_memory)
from fixture import exact_row, ndjson, recovery_row, row_index, timestamp
from lib import Bog, expect, run

BASE, SEALED, END = 48_000, 96_000, 100_000


def reap(bog, killed_at):
    action = "Bog to be reaped within 2s after SIGKILL"
    deadline = killed_at + 2
    try:
        code = bog.proc.wait(timeout=remaining(deadline, action))
    except subprocess.TimeoutExpired:
        code = None
    expect(code == -signal.SIGKILL and time.monotonic() <= deadline, action, f"exit {code}")


def crash(bog, deadline):
    barrier = threading.Barrier(WRITERS)
    lock = threading.Lock()
    crashed = threading.Event()
    killed_at = None
    submitted, acknowledged = set(), set()
    action = "eight simultaneous final POSTs and SIGKILL upon the first received 204"

    def writer(first):
        nonlocal killed_at
        body = ndjson(recovery_row(i) for i in range(first, first + BATCH))
        with Client(bog) as client:
            try:
                client.prepare(deadline, action)
                barrier.wait(timeout=remaining(deadline, action))
                client.putrequest("POST", "/ingest")
                client.putheader("Content-Type", NDJSON["Content-Type"])
                client.putheader("Content-Length", str(len(body)))
                client.endheaders()
                with lock:
                    submitted.add(first)
                client.send(body)
                with client.getresponse() as response:
                    expect(response.status == 204, action, f"row {first}: HTTP {response.status}")
                    with lock:
                        acknowledged.add(first)
                        if killed_at is None:
                            expect(bog.proc.poll() is None, action, f"Bog exited {bog.proc.returncode}")
                            killed_at = time.monotonic()
                            bog.proc.send_signal(signal.SIGKILL)
                            crashed.set()
            except (ConnectionError, http.client.IncompleteRead) as exc:
                with lock:
                    expect(killed_at is not None, action, f"request for {first} failed before SIGKILL: {exc!r}")
            except (OSError, http.client.HTTPException, threading.BrokenBarrierError) as exc:
                expect(False, action, repr(exc))

    writers = [launch(writer, first) for first in range(SEALED, END, BATCH)]
    while not crashed.wait(min(0.02, remaining(deadline, action))):
        for writer_result in writers:
            if writer_result.done():
                writer_result.result()
        expect(any(not result.done() for result in writers), action, "no final POST was acknowledged")
    reaper = launch(reap, bog, killed_at)
    for writer_result in writers:
        finish(writer_result, deadline, "all received final 204s to be recorded")
    return submitted, acknowledged, reaper


def recover(client, deadline, submitted, acknowledged):
    previous = -1
    sizes = [0] * (END // BATCH)
    for row in walk(client, deadline):
        index = row_index(row, "/query recovery")
        expect(previous < index < END, "recovered timestamps once in ascending submitted order",
               f"row {index} after {previous}")
        exact_row(row, recovery_row(index), "/query recovery", index=index)
        sizes[index // BATCH] += 1
        previous = index

    for batch, count in enumerate(sizes):
        first = batch * BATCH
        if first < SEALED or first in acknowledged:
            allowed = (BATCH,)
        elif first in submitted:
            allowed = (0, BATCH)
        else:
            allowed = (0,)
        expect(count in allowed, f"recovered batch {first} to have {' or '.join(map(str, allowed))} exact rows",
               f"{count} rows")


def journey(args, bog: Bog):
    binary = Path(__file__).resolve().parents[2] / "bog-v7.5.0"
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise RuntimeError("bundled executable is missing or not executable: bog-v7.5.0")
    baseline = Bog(binary, args.workdir)
    work = Work(79)
    with cleanup(baseline):
        start(baseline)
        with work.phase() as deadline, Client(baseline) as client:
            ingest_range(baseline, recovery_row, 0, BASE, deadline, writers=1)
            checkpoint(client, deadline, "rows", BASE)
        stop(baseline)

    with cleanup(bog), watch_memory(bog):
        start(bog, fresh=False)
        with work.phase() as deadline, Client(bog) as client:
            search(client, route(start=timestamp(0), end=timestamp(1), limit=2), [recovery_row(0)], deadline)
            ingest_range(bog, recovery_row, BASE, SEALED, deadline)
            checkpoint(client, deadline, "archived_rows", SEALED)
            peak(bog)
            submitted, acknowledged, reaper = crash(bog, deadline)
        reaper.result()

        start(bog, fresh=False)
        with work.phase() as deadline, Client(bog) as client:
            recover(client, deadline, submitted, acknowledged)
            peak(bog)
        stop(bog)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
