"""Search sealed and live history while ingest, SSE and memory stay available."""

import threading
import time

from contract import (Client, Work, checkpoint, cleanup, document, finish, ingest_range,
                      launch, peak, post, route, search, start, stop, watch_memory)
from fixture import PROBE, address, digest, mixed_row
from lib import Bog, expect, run
from tail import Tail

FIRST, LAST, PROBE_INDEX = 250_000, 1_000_000, 1_000_003
RAW = route(contains=PROBE, limit=3)
AUTH = route("/events", class_uid=3002, status_id=1, limit=3, **{"user.name": PROBE})


def auth_fields(i):
    return {"class_uid": 3002, "status_id": 1, "user.name": PROBE,
            "src_endpoint.ip": address(*digest(i)[:3])}


def poll(bog, path, rows, events, stop_polling, deadline):
    tick = time.monotonic()
    with Client(bog) as client:
        while not stop_polling.wait(max(0, tick - time.monotonic())):
            search(client, path, rows, deadline, events=events)
            tick += 0.2


def after_probe(bog, first, last, deadline):
    with Client(bog) as client:
        search(client, RAW, [first, last], deadline)
    with Client(bog) as client:
        search(client, AUTH, [first, last], deadline, events=[auth_fields(3), auth_fields(PROBE_INDEX)])


def journey(args, bog: Bog):
    first, last = mixed_row(3), mixed_row(PROBE_INDEX)
    samples = [mixed_row(FIRST), mixed_row(625_000), last]
    with cleanup(bog), watch_memory(bog):
        start(bog)
        with Work(104).phase() as deadline, Client(bog) as admin:
            size = ingest_range(bog, mixed_row, 0, FIRST, deadline)
            checkpoint(admin, deadline, "archived_rows", FIRST)
            first_peak = peak(bog)

            ready_by = min(deadline, time.monotonic() + 2)
            with Tail(bog, samples, ready_by) as tail:
                tail.wait_ready(ready_by)
                done = threading.Event()
                readers = [
                    launch(poll, bog, RAW, [first], None, done, deadline),
                    launch(poll, bog, AUTH, [first], [auth_fields(3)], done, deadline),
                ]

                def on_ack(index, ack):
                    if index in (FIRST, 625_000):
                        tail.check_row(mixed_row(index), ack)

                try:
                    size += ingest_range(bog, mixed_row, FIRST, LAST, deadline, on_ack=on_ack)
                    checkpoint(admin, deadline, "archived_rows", LAST)
                finally:
                    done.set()
                for reader in readers:
                    finish(reader, deadline, "wave two searches to finish through sealing")
                peak(bog)

                ack = post(admin, [last], deadline)
                probe_by = min(deadline, ack + 1)
                after_probe(bog, first, last, probe_by)
                tail.check_row(last, ack)
                checkpoint(admin, deadline, "archived_rows", LAST)

            status = document(admin, "/statusz", deadline)
            available = status.get("filesystem_available_bytes")
            budget = status.get("resident_memory_budget_bytes")
            expect(type(available) is int and available > 0 and budget == 67_108_864,
                   "/statusz to report positive filesystem_available_bytes and resident_memory_budget_bytes=67108864",
                   f"filesystem_available_bytes={available!r}, resident_memory_budget_bytes={budget!r}")
            final_peak = peak(bog)
            expect(final_peak <= first_peak + 8192, "final VmHWM within 8192 KiB of wave one VmHWM",
                   f"{final_peak} KiB after wave two, {first_peak} KiB after wave one")
            if size + len(last["line"]) + 1 != 105_106_692:
                raise RuntimeError(f"wrong mixed fixture size: {size + len(last['line']) + 1}")
        stop(bog)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
